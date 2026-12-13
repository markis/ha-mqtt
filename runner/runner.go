// Package runner supervises a decoder and drives an application's main loop:
// startup, restart after failure, sleep mode, health-check heartbeats and
// graceful shutdown.
//
// The same harness fits a Bluetooth decoder that scans for advertisements and
// an SDR decoder that streams samples: both expose a start/stop lifecycle and
// three channels for messages, errors and unexpected stops.
package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/markis/ha-mqtt/healthcheck"
)

// DefaultCheckInterval is the period of the sleep and health ticker when
// Options.CheckInterval is zero.
const DefaultCheckInterval = 5 * time.Second

// Errors returned by New.
var (
	// ErrSourceRequired is returned when Options.Source is nil.
	ErrSourceRequired = errors.New("runner requires a source")
	// ErrHandlerRequired is returned when Options.HandleMessage is nil.
	ErrHandlerRequired = errors.New("runner requires a message handler")
)

// Source is the decoder contract the runner supervises.
type Source[M any] interface {
	// Start begins decoding; it returns after the workers are launched.
	Start(ctx context.Context) error
	// Stop stops decoding and releases the underlying hardware.
	Stop() error
	// IsRunning reports whether the source is currently decoding.
	IsRunning() bool
	// Channels returns the message, error and unexpected-stop channels. It is
	// called again after every restart and sleep cycle, because those recreate
	// them.
	Channels() (<-chan M, <-chan error, <-chan struct{})
	// SetOnDeviceAcquired registers a callback invoked after every successful
	// device (re-)acquisition.
	SetOnDeviceAcquired(fn func())
}

// Options configures a Runner.
type Options[M any] struct {
	// Name is the application name used in log messages.
	Name string
	// Version is logged at startup.
	Version string
	// Logger receives lifecycle diagnostics. Nil means slog.Default().
	Logger *slog.Logger
	// Source is the supervised decoder.
	Source Source[M]
	// HandleMessage processes one decoded update. Errors are logged and do
	// not stop the runner, because one malformed update must not take the
	// bridge offline.
	HandleMessage func(M) error
	// OnStart runs before the first source start, once signal handling is
	// installed. Its error aborts Run; typically it connects the MQTT bridge.
	OnStart func() error
	// OnShutdown runs once when the runner shuts down, before the source is
	// stopped. Typically it publishes offline availability and disconnects.
	OnShutdown func()
	// ShouldSleep reports whether every device has reported since the last
	// sleep cycle. Nil, or a non-positive SleepFor, disables sleep mode.
	ShouldSleep func() bool
	// SleepFor is how long sleep mode lasts.
	SleepFor time.Duration
	// OnSleep resets the application's reported-device tracking after the
	// source stops, before the sleep begins.
	OnSleep func()
	// HealthCheck is touched after a message is processed without error, on
	// every successful acquisition, and periodically during sleep mode. Nil
	// disables it.
	HealthCheck *healthcheck.File
	// CheckInterval is the period of the sleep and health ticker. Zero means
	// DefaultCheckInterval.
	CheckInterval time.Duration
}

// Runner supervises a Source and drives the application main loop.
type Runner[M any] struct {
	opts   Options[M]
	logger *slog.Logger

	// cancel is installed by Run and may be called by Shutdown or the signal
	// handler, so both the write and the reads take the lock.
	cancelMux sync.Mutex
	cancel    context.CancelFunc
	stopped   bool

	stopOnce sync.Once
}

// New creates a Runner and wires the health-check heartbeat into the source's
// acquisition callback.
func New[M any](opts Options[M]) (*Runner[M], error) {
	if opts.Source == nil {
		return nil, ErrSourceRequired
	}
	if opts.HandleMessage == nil {
		return nil, ErrHandlerRequired
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	healthCheck := opts.HealthCheck
	opts.Source.SetOnDeviceAcquired(func() {
		if err := healthCheck.Touch(); err != nil {
			logger.Warn("Failed to write health check after device acquisition", "error", err)
		}
	})

	return &Runner[M]{opts: opts, logger: logger}, nil
}

// Run starts the application and blocks until a signal arrives. It returns
// the source's fatal startup error, or nil after a clean shutdown.
func (r *Runner[M]) Run() error {
	r.logger.Info("Starting "+r.opts.Name, "version", r.opts.Version)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if !r.installCancel(cancel) {
		// Shutdown ran before Run: do not start a source that is already
		// meant to be stopped.
		return nil
	}

	r.setupSignalHandling(ctx, cancel)

	if r.opts.OnStart != nil {
		if err := r.opts.OnStart(); err != nil {
			return fmt.Errorf("failed to start application: %w", err)
		}
	}

	defer r.Shutdown()

	return r.runLoop(ctx)
}

// installCancel stores the run context's cancel function and reports whether
// the runner may start. It returns false when Shutdown already ran, so a
// source is never started after an external shutdown request.
func (r *Runner[M]) installCancel(cancel context.CancelFunc) bool {
	r.cancelMux.Lock()
	defer r.cancelMux.Unlock()

	if r.stopped {
		return false
	}

	r.cancel = cancel

	return true
}

// Shutdown requests the run loop to stop, runs the shutdown hook once and
// stops the source. It is safe to call from any goroutine; subsequent calls
// are no-ops. Run observes the canceled context and returns, so an external
// caller sees the same shutdown sequence as a signal.
func (r *Runner[M]) Shutdown() {
	r.cancelMux.Lock()
	r.stopped = true
	cancel := r.cancel
	r.cancelMux.Unlock()

	if cancel != nil {
		cancel()
	}

	r.stopOnce.Do(func() {
		if r.opts.OnShutdown != nil {
			r.opts.OnShutdown()
		}

		if err := r.opts.Source.Stop(); err != nil {
			r.logger.Debug("Error stopping source", "error", err)
		}
	})
}

// setupSignalHandling cancels the run context on SIGINT or SIGTERM.
func (r *Runner[M]) setupSignalHandling(ctx context.Context, cancel context.CancelFunc) {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		defer signal.Stop(sigChan)

		select {
		case sig := <-sigChan:
			r.logger.Info("Received signal", "signal", sig)
			cancel()
		case <-ctx.Done():
		}
	}()
}

// runLoop blocks on the source channels instead of polling, which keeps idle
// CPU usage flat.
func (r *Runner[M]) runLoop(ctx context.Context) error {
	ticker := time.NewTicker(r.checkInterval())
	defer ticker.Stop()

	if err := r.ensureRunning(ctx); err != nil {
		return err
	}

	msgChan, errChan, doneChan := r.sourceChannels()

	for {
		select {
		case <-ctx.Done():
			return nil
		case msg, ok := <-msgChan:
			if !ok {
				// A closed channel is always ready. Stop selecting on it so the
				// loop does not spin on its zero value until the next restart.
				msgChan = nil
				continue
			}
			r.handleMessage(msg)
		case err, ok := <-errChan:
			if !ok {
				errChan = nil
				continue
			}
			r.handleSourceError(ctx, err)
			msgChan, errChan, doneChan = r.sourceChannels()
		case _, ok := <-doneChan:
			if !ok {
				doneChan = nil
				continue
			}
			r.handleSourceStopped(ctx)
			msgChan, errChan, doneChan = r.sourceChannels()
		case <-ticker.C:
			r.handlePeriodicCheck(ctx)
			msgChan, errChan, doneChan = r.sourceChannels()
		}
	}
}

// sourceChannels returns the source's current channels, which are recreated by
// every restart and sleep cycle.
func (r *Runner[M]) sourceChannels() (<-chan M, <-chan error, <-chan struct{}) {
	return r.opts.Source.Channels()
}

// handleMessage records the heartbeat after a successful update and delegates
// the update. A failed update must not look healthy: the bridge touches the
// heartbeat when it publishes, so a broker outage shows up here.
func (r *Runner[M]) handleMessage(msg M) {
	if err := r.opts.HandleMessage(msg); err != nil {
		r.logger.Error("Failed to process update", "error", err)
		return
	}

	if err := r.opts.HealthCheck.Touch(); err != nil {
		r.logger.Warn("Failed to write health check", "error", err)
	}
}

// handleSourceError restarts the source after a fatal error.
func (r *Runner[M]) handleSourceError(ctx context.Context, err error) {
	r.logger.Error("Source error", "error", err)

	if stopErr := r.opts.Source.Stop(); stopErr != nil {
		r.logger.Debug("Error stopping source", "error", stopErr)
	}

	if restartErr := r.ensureRunning(ctx); restartErr != nil {
		r.logger.Error("Failed to restart source", "error", restartErr)
	}
}

// handleSourceStopped restarts the source unless the stop was the expected
// one at the beginning of sleep mode.
func (r *Runner[M]) handleSourceStopped(ctx context.Context) {
	if r.shouldSleep() {
		return // Expected stop for sleep mode
	}

	r.logger.Warn("Source stopped unexpectedly, restarting...")

	if err := r.ensureRunning(ctx); err != nil {
		r.logger.Error("Failed to restart source", "error", err)
	}
}

// handlePeriodicCheck runs sleep mode and the health check.
func (r *Runner[M]) handlePeriodicCheck(ctx context.Context) {
	if isDone(ctx) {
		// A tick can race with cancellation in the caller's select; shutting
		// down must not stop the source a second time by entering sleep again.
		return
	}

	if r.shouldSleep() {
		if err := r.enterSleepMode(ctx); err != nil {
			r.logger.Error("Error during sleep mode", "error", err)
		}
		if err := r.ensureRunning(ctx); err != nil {
			r.logger.Error("Failed to restart source after sleep", "error", err)
		}
		return
	}

	if !r.opts.Source.IsRunning() {
		if err := r.ensureRunning(ctx); err != nil {
			r.logger.Error("Failed to ensure source running", "error", err)
		}
	}
}

// ensureRunning starts the source when it is not running. A canceled context
// means the runner is shutting down: every restart path funnels through here,
// so refusing to start covers the sleep, error and unexpected-stop cases and
// avoids bringing the source up only to shut it down again.
func (r *Runner[M]) ensureRunning(ctx context.Context) error {
	if isDone(ctx) || r.opts.Source.IsRunning() {
		return nil
	}

	r.logger.Info("Starting source")

	if err := r.opts.Source.Start(ctx); err != nil {
		return fmt.Errorf("failed to start source: %w", err)
	}

	return nil
}

// shouldSleep reports whether sleep mode applies and every device reported.
func (r *Runner[M]) shouldSleep() bool {
	if r.opts.SleepFor <= 0 || r.opts.ShouldSleep == nil {
		return false
	}

	return r.opts.ShouldSleep()
}

// isDone reports whether ctx has been canceled. The runner stops the source
// once the loop observes the cancellation, so restarting it at that point
// would only start it to shut it down again.
func isDone(ctx context.Context) bool {
	return ctx.Err() != nil
}

// enterSleepMode stops the source, resets the reported tracking and sleeps
// until the timer expires or the context is canceled. The heartbeat is touched
// on every check tick during the sleep: nothing else does, and a health check
// whose staleness threshold is shorter than SleepFor would otherwise mark a
// correctly sleeping bridge unhealthy.
func (r *Runner[M]) enterSleepMode(ctx context.Context) error {
	r.logger.Info("All devices reported, entering sleep mode", "duration", r.opts.SleepFor)

	if err := r.opts.Source.Stop(); err != nil {
		r.logger.Warn("Failed to stop source for sleep", "error", err)
	}

	if r.opts.OnSleep != nil {
		r.opts.OnSleep()
	}

	sleepTimer := time.NewTimer(r.opts.SleepFor)
	defer sleepTimer.Stop()

	heartbeat := time.NewTicker(r.checkInterval())
	defer heartbeat.Stop()

	for {
		select {
		case <-sleepTimer.C:
			r.logger.Info("Sleep complete, resuming operations")
			return nil
		case <-ctx.Done():
			return nil
		case <-heartbeat.C:
			if err := r.opts.HealthCheck.Touch(); err != nil {
				r.logger.Warn("Failed to write health check during sleep", "error", err)
			}
		}
	}
}

// checkInterval returns the configured ticker period or the default.
func (r *Runner[M]) checkInterval() time.Duration {
	if r.opts.CheckInterval > 0 {
		return r.opts.CheckInterval
	}

	return DefaultCheckInterval
}
