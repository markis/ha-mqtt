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
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/markis/ha-mqtt/healthcheck"
)

// DefaultCheckInterval is the period of the sleep and health ticker when
// Options.CheckInterval is zero.
const DefaultCheckInterval = 5 * time.Second

// Restart backoff defaults. A source that starts and then fails immediately
// (a dongle that enumerates and then errors, a radio that fails its first
// scan) would otherwise be stopped and started unthrottled.
const (
	// DefaultRestartBackoff is the delay before the first restart when
	// Options.RestartBackoff is zero.
	DefaultRestartBackoff = time.Second
	// DefaultRestartBackoffMax caps the doubled delay when
	// Options.RestartBackoffMax is zero.
	DefaultRestartBackoffMax = 30 * time.Second
	// DefaultRestartStableAfter is how long a source must run before the next
	// restart starts from the base delay again, when
	// Options.RestartStableAfter is zero.
	DefaultRestartStableAfter = time.Minute
)

// Errors returned by New.
var (
	// ErrSourceRequired is returned when Options.Source is nil.
	ErrSourceRequired = errors.New("runner requires a source")
	// ErrHandlerRequired is returned when Options.HandleMessage is nil.
	ErrHandlerRequired = errors.New("runner requires a message handler")
	// ErrAlreadyRunning is returned by Run when a run is already in progress.
	ErrAlreadyRunning = errors.New("runner is already running")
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
}

// DeviceAcquisitionNotifier is an optional Source extension: a source that
// implements it has the runner's health-check callback registered through
// SetOnDeviceAcquired. Sources without it still run, they just do not refresh
// the heartbeat on acquisition.
type DeviceAcquisitionNotifier interface {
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
	// OnStart runs before the first source start. Its error aborts Run, after
	// the shutdown hook has cleaned up any partial start; typically it
	// connects the MQTT bridge.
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
	// RestartBackoff is the delay before restarting a source that reported an
	// error or stopped unexpectedly. It doubles after each consecutive restart
	// up to RestartBackoffMax, and resets once the source has run for
	// RestartStableAfter. Zero means DefaultRestartBackoff.
	RestartBackoff time.Duration
	// RestartBackoffMax caps RestartBackoff. Zero means
	// DefaultRestartBackoffMax.
	RestartBackoffMax time.Duration
	// RestartStableAfter is how long a source must run before the next restart
	// starts from RestartBackoff again. Zero means
	// DefaultRestartStableAfter.
	RestartStableAfter time.Duration
}

// Runner supervises a Source and drives the application main loop.
type Runner[M any] struct {
	opts   Options[M]
	logger *slog.Logger

	// lifecycleMux guards the run state shared by Run and Shutdown.
	lifecycleMux sync.Mutex
	// cancel stops the current run; nil between runs.
	cancel context.CancelFunc
	// running is true while Run is executing.
	running bool
	// stopped records a Shutdown request made outside a run.
	stopped bool
	// shutdownDone makes the shutdown hook run once per run.
	shutdownDone bool

	// restartBackoff and startedAt are owned by the run loop goroutine, which
	// is the only caller of restartSource and ensureRunning.
	restartBackoff time.Duration
	startedAt      time.Time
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
	if notifier, ok := opts.Source.(DeviceAcquisitionNotifier); ok {
		notifier.SetOnDeviceAcquired(func() {
			if err := healthCheck.Touch(); err != nil {
				logger.Warn("Failed to write health check after device acquisition", "error", err)
			}
		})
	}

	return &Runner[M]{opts: opts, logger: logger}, nil
}

// Run starts the application and blocks until ctx is canceled, then runs the
// shutdown sequence and returns. A source that fails to start or to restart is
// returned as an error, so the process can exit and its supervisor can restart
// it; a clean shutdown returns nil.
//
// A Runner may be run more than once: the lifecycle state is reset when Run
// returns, so a later Run starts the source and runs OnStart again. Run and
// Shutdown are safe to call from different goroutines; a second concurrent Run
// returns ErrAlreadyRunning.
//
// Run installs no signal handlers, so an application can run two runners, add
// its own shutdown trigger or drive a test without sending real signals. Use
// RunWithSignals for the common case of a process that stops on SIGINT or
// SIGTERM.
func (r *Runner[M]) Run(ctx context.Context) error {
	r.logger.Info("Starting "+r.opts.Name, "version", r.opts.Version)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	r.lifecycleMux.Lock()
	if r.running {
		r.lifecycleMux.Unlock()
		return ErrAlreadyRunning
	}
	if r.stopped {
		// Shutdown ran while no Run was active: consume the request and do not
		// start a source, but leave the runner reusable.
		r.stopped = false
		r.lifecycleMux.Unlock()
		return nil
	}
	r.running = true
	r.stopped = false
	r.shutdownDone = false
	r.cancel = cancel
	r.lifecycleMux.Unlock()

	// A previous run may have left the backoff high; every run starts fresh.
	r.restartBackoff = 0
	r.startedAt = time.Time{}

	// Defer before OnStart: a failed start can leave a partially connected
	// bridge behind, and the shutdown hook is what releases those resources.
	defer func() {
		r.Shutdown()

		r.lifecycleMux.Lock()
		r.running = false
		r.cancel = nil
		r.stopped = false
		r.shutdownDone = false
		r.lifecycleMux.Unlock()
	}()

	if r.opts.OnStart != nil {
		if err := r.opts.OnStart(); err != nil {
			return fmt.Errorf("failed to start application: %w", err)
		}
	}

	return r.runLoop(runCtx)
}

// RunWithSignals runs the application until SIGINT or SIGTERM arrives. It is a
// convenience wrapper around Run for applications that own the process.
func (r *Runner[M]) RunWithSignals() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	return r.Run(ctx)
}

// Shutdown requests the run loop to stop, runs the shutdown hook once per run
// and stops the source. It is safe to call from any goroutine; repeated calls
// during the same run are no-ops. Run observes the canceled context and
// returns, so an external caller sees the same shutdown sequence as a signal.
func (r *Runner[M]) Shutdown() {
	r.lifecycleMux.Lock()
	r.stopped = true
	cancel := r.cancel
	runHook := !r.shutdownDone
	r.shutdownDone = true
	r.lifecycleMux.Unlock()

	if cancel != nil {
		cancel()
	}

	if !runHook {
		return
	}

	if r.opts.OnShutdown != nil {
		r.opts.OnShutdown()
	}

	if err := r.opts.Source.Stop(); err != nil {
		r.logger.Debug("Error stopping source", "error", err)
	}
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
		case sourceErr, ok := <-errChan:
			if !ok {
				errChan = nil
				continue
			}
			if err := r.handleSourceError(ctx, sourceErr); err != nil {
				return err
			}
			msgChan, errChan, doneChan = r.sourceChannels()
		case _, ok := <-doneChan:
			if !ok {
				doneChan = nil
				continue
			}
			if err := r.handleSourceStopped(ctx); err != nil {
				return err
			}
			msgChan, errChan, doneChan = r.sourceChannels()
		case <-ticker.C:
			if err := r.handlePeriodicCheck(ctx); err != nil {
				return err
			}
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

// handleSourceError restarts the source after a fatal error. A source that
// cannot be restarted is fatal, like a failed startup, so the process exits and
// its supervisor can restart it.
func (r *Runner[M]) handleSourceError(ctx context.Context, err error) error {
	r.logger.Error("Source error", "error", err)

	if stopErr := r.opts.Source.Stop(); stopErr != nil {
		r.logger.Debug("Error stopping source", "error", stopErr)
	}

	return r.restartSource(ctx)
}

// handleSourceStopped restarts the source after an unexpected stop.
//
// The stop the runner requests for sleep mode is never observed here: the loop
// is blocked inside enterSleepMode while it happens and re-fetches the source
// channels afterwards. A done signal therefore always means the source stopped
// on its own, even when every device has already reported; inferring a sleep
// entry from ShouldSleep() masked such a crash as a normal sleep cycle and
// delayed the restart by the whole SleepFor.
func (r *Runner[M]) handleSourceStopped(ctx context.Context) error {
	r.logger.Warn("Source stopped unexpectedly, restarting...")

	return r.restartSource(ctx)
}

// handlePeriodicCheck runs sleep mode and the health check.
func (r *Runner[M]) handlePeriodicCheck(ctx context.Context) error {
	if isDone(ctx) {
		// A tick can race with cancellation in the caller's select; shutting
		// down must not stop the source a second time by entering sleep again.
		return nil
	}

	if r.shouldSleep() {
		if err := r.enterSleepMode(ctx); err != nil {
			return fmt.Errorf("sleep mode failed: %w", err)
		}

		// Resuming after a planned sleep is not an error restart, so start
		// immediately and let the next unintended stop start a fresh backoff.
		r.restartBackoff = 0
		return r.ensureRunning(ctx)
	}

	if !r.opts.Source.IsRunning() {
		return r.restartSource(ctx)
	}

	return nil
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

	r.startedAt = time.Now()

	return nil
}

// restartSource waits out the restart backoff and then starts the source. The
// delay doubles on every consecutive restart, capped by RestartBackoffMax, and
// starts from RestartBackoff again once the source has been up for
// RestartStableAfter, so a source that fails immediately cannot spin.
func (r *Runner[M]) restartSource(ctx context.Context) error {
	if isDone(ctx) {
		return nil
	}

	if !r.startedAt.IsZero() && time.Since(r.startedAt) >= r.restartStableAfter() {
		r.restartBackoff = 0
	}

	if r.restartBackoff == 0 {
		r.restartBackoff = r.restartBackoffBase()
	} else {
		r.restartBackoff = min(r.restartBackoff*2, r.restartBackoffLimit())
	}

	r.logger.Warn("Waiting before restarting source", "delay", r.restartBackoff)

	delayTimer := time.NewTimer(r.restartBackoff)
	defer delayTimer.Stop()

	select {
	case <-delayTimer.C:
	case <-ctx.Done():
		return nil
	}

	return r.ensureRunning(ctx)
}

// restartBackoffBase returns the configured first restart delay or the default.
func (r *Runner[M]) restartBackoffBase() time.Duration {
	if r.opts.RestartBackoff > 0 {
		return r.opts.RestartBackoff
	}

	return DefaultRestartBackoff
}

// restartBackoffLimit returns the configured cap on the restart delay, never
// below the base delay.
func (r *Runner[M]) restartBackoffLimit() time.Duration {
	limit := DefaultRestartBackoffMax
	if r.opts.RestartBackoffMax > 0 {
		limit = r.opts.RestartBackoffMax
	}

	return max(limit, r.restartBackoffBase())
}

// restartStableAfter returns the uptime that resets the backoff, or the default.
func (r *Runner[M]) restartStableAfter() time.Duration {
	if r.opts.RestartStableAfter > 0 {
		return r.opts.RestartStableAfter
	}

	return DefaultRestartStableAfter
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
