package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"xdts.io/mysql/internal/config"
	"xdts.io/mysql/internal/credential"
	"xdts.io/mysql/internal/manager"
	"xdts.io/mysql/internal/manager/pki"
	"xdts.io/mysql/internal/manager/repository/mysql"
	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

type managerStorage interface {
	store.Interface
	store.OwnershipChecker
}

type managerRuntime interface {
	Run(context.Context) error
	Ready() <-chan struct{}
	Handler() http.Handler
}

// defaultInstanceStopTimeout bounds how long one manager instance may take to wind
// down once it is out of service. A healthy wind-down is short: at most one state
// transaction (10 s) that was already running, the publication worker (bounded by
// its own publish timeouts) and the bus (RPC listener 5 s, directory 3 s). The
// bound only has to tell a slow wind-down from one that will never finish.
const defaultInstanceStopTimeout = 30 * time.Second

// errInstanceStopTimeout is the cause of a fatal managerInstanceError: a step of
// the instance wind-down did not finish within the bound.
var errInstanceStopTimeout = errors.New("manager instance did not stop in time")

type managerService struct {
	retryInterval     time.Duration
	checkInterval     time.Duration
	stopTimeout       time.Duration // Wind-down bound per instance; zero means defaultInstanceStopTimeout.
	openStorage       func(string) (managerStorage, error)
	openBus           func(*config.Config) (transport.Bus, error)
	newManagerRuntime func(*corev1alpha1.ManagerBootstrap, store.Interface, transport.Bus) (managerRuntime, error)
}

// managerInstanceError identifies a lifecycle boundary without exposing remote
// authentication responses or stored credentials through Error or logging.
type managerInstanceError struct {
	stage string // Fixed lifecycle stage; safe to include in operational logs.
	cause error  // Original failure retained for errors.Is/As, never formatted.
	// fatal marks a failure the process must not recover from in place. The
	// instance that failed is still running something that did not stop, and a
	// second instance next to it would give one database two owners. Only a new
	// process restores the one-owner guarantee, so the supervisor stops retrying.
	fatal bool
}

// Error describes the service startup or runtime failure.
func (e *managerInstanceError) Error() string { return "manager instance failed during " + e.stage }

// Unwrap returns the underlying error.
func (e *managerInstanceError) Unwrap() error { return e.cause }

// managerInstance is the local instance lifecycle, not a cluster leadership lease.
// Every healthy instance publishes its own immutable gate concurrently.
type managerInstance struct {
	handler http.Handler
	ctx     context.Context
	cancel  context.CancelFunc
}

// instanceTeardown collects the wind-down steps of one manager instance and runs
// them last-in-first-out under one deadline. Without the deadline a step that never
// returns, such as a Run loop stuck in a handler that ignores cancellation, would
// stall the supervisor for good: the instance would neither restart nor let the
// process exit, while /livez keeps reporting the process as alive.
type instanceTeardown struct {
	steps []teardownStep
}

type teardownStep struct {
	stage string // Fixed step name; safe to include in operational logs.
	stop  func()
}

// add registers a step. Steps run in reverse order of registration, so a step may
// rely on everything registered before it still being open.
func (t *instanceTeardown) add(stage string, stop func()) {
	t.steps = append(t.steps, teardownStep{stage: stage, stop: stop})
}

// run executes the steps on one goroutine and waits for them at most timeout. It
// returns the stage that was still running when the time was up, or "" when every
// step finished. After a timeout the stuck step keeps running; the caller must not
// start anything that depends on it having finished.
func (t *instanceTeardown) run(timeout time.Duration) string {
	if len(t.steps) == 0 {
		return ""
	}
	var current atomic.Int64 // Index of the step being run.
	current.Store(int64(len(t.steps) - 1))
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := len(t.steps) - 1; i >= 0; i-- {
			current.Store(int64(i))
			t.steps[i].stop()
		}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return ""
	case <-timer.C:
	}
	select {
	case <-done: // Finished at the deadline: not a stall.
		return ""
	default:
	}
	return t.steps[current.Load()].stage
}

type managerReadinessHandler struct {
	active     atomic.Pointer[managerInstance]
	retryAfter string
}

func (g *managerReadinessHandler) clear(instance *managerInstance) {
	if instance == nil {
		instance = g.active.Swap(nil)
	} else if !g.active.CompareAndSwap(instance, nil) {
		return
	}
	if instance != nil {
		instance.cancel()
	}
}

// ServeHTTP exposes healthy manager instances and reports readiness. It does not
// check the database: the instance's own loop does that once per interval and
// ends the instance when the storage reports a lasting failure. Probing here
// would cost the database one round trip for every request, including every
// unauthenticated one, and one slow answer would end the instance.
func (g *managerReadinessHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.URL.Path == "/livez" {
		_, _ = w.Write([]byte("ok"))
		return
	}
	instance := g.active.Load()
	if instance != nil && instance.ctx.Err() == nil {
		if r.URL.Path == "/readyz" || r.URL.Path == "/healthz" {
			_, _ = w.Write([]byte("ok"))
		} else {
			instance.handler.ServeHTTP(w, r)
		}
		return
	}
	w.Header().Set("Retry-After", g.retryAfter)
	if r.URL.Path == "/readyz" || r.URL.Path == "/healthz" {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write([]byte(`{"error":"manager unavailable"}`))
}

func (s *managerService) supervise(ctx context.Context, cfg *config.Config, gate *managerReadinessHandler, openDefaultBus func(*config.Config) (transport.Bus, error)) error {
	retry := s.retryInterval
	if retry == 0 {
		retry = 2 * time.Second
	}
	for ctx.Err() == nil {
		err := s.runInstance(ctx, cfg, gate, openDefaultBus)
		failure, isInstanceError := errors.AsType[*managerInstanceError](err)
		if isInstanceError && failure.fatal {
			// Reported even while the process is stopping: a stop that did not
			// finish is a failure, and the exit status must say so.
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
		stage, errorType := "run_instance", fmt.Sprintf("%T", err)
		if isInstanceError {
			stage, errorType = failure.stage, fmt.Sprintf("%T", failure.cause)
		}
		slog.Warn("manager instance restarting", slog.String("stage", stage), slog.String("error_type", errorType), slog.Any("error", err), slog.Duration("retry_in", retry))
		timer := time.NewTimer(retry)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}

// stopInstance winds the instance down within the stop bound. A step that does not
// finish in time is turned into a fatal failure, replacing whatever ended the
// instance: retrying in place would stack a new instance on top of one that is
// still running, so the only way back to a healthy state is a new process.
func (s *managerService) stopInstance(teardown *instanceTeardown, result *error) {
	timeout := s.stopTimeout
	if timeout == 0 {
		timeout = defaultInstanceStopTimeout
	}
	stage := teardown.run(timeout)
	if stage == "" {
		return
	}
	trigger := "shutdown" // runInstance returns nil only when the process is stopping.
	if failure, ok := errors.AsType[*managerInstanceError](*result); ok {
		trigger = failure.stage
	}
	slog.Error("manager instance did not stop in time", slog.String("stage", stage), slog.String("trigger", trigger), slog.Duration("waited", timeout))
	*result = &managerInstanceError{stage: stage, cause: errInstanceStopTimeout, fatal: true}
}

func (s *managerService) runInstance(ctx context.Context, cfg *config.Config, gate *managerReadinessHandler, openDefaultBus func(*config.Config) (transport.Bus, error)) (err error) {
	openStorage := s.openStorage
	if openStorage == nil {
		openStorage = func(dsn string) (managerStorage, error) {
			key, err := credential.Local(cfg.Manager.GetCredentialKeyFile(), cfg.SigningKeyPath()+".xdts-key")
			if err != nil {
				return nil, err
			}
			return mysql.New(dsn, key)
		}
	}
	storage, err := openStorage(cfg.Manager.GetSchemaDSN())
	if err != nil {
		return &managerInstanceError{stage: "open_storage", cause: err}
	}
	var teardown instanceTeardown
	defer s.stopInstance(&teardown, &err)
	teardown.add("close_storage", func() { _ = storage.Close() })
	var bus transport.Bus
	if s.openBus != nil {
		bus, err = s.openBus(cfg)
	} else {
		bus, err = openDefaultBus(cfg)
	}
	if err != nil {
		return &managerInstanceError{stage: "open_transport", cause: err}
	}
	teardown.add("close_transport", func() { _ = bus.Close() })
	newManagerRuntime := s.newManagerRuntime
	if newManagerRuntime == nil {
		newManagerRuntime = func(bootstrap *corev1alpha1.ManagerBootstrap, storage store.Interface, bus transport.Bus) (managerRuntime, error) {
			issuer, err := pki.Open(cfg.TransportConfig().CAFile, cfg.SigningKeyPath())
			if err != nil {
				return nil, err
			}
			return manager.New(bootstrap, storage, bus, manager.NodeProvisioning{Issuer: issuer, Managers: cfg.P2P.GetAdvertise()})
		}
	}
	managerRuntime, err := newManagerRuntime(cfg.Manager, storage, bus)
	if err != nil {
		return &managerInstanceError{stage: "initialize_runtime", cause: err}
	}
	if ctx.Err() != nil {
		return nil
	}
	instanceContext, cancel := context.WithCancel(ctx)
	defer cancel()
	instance := &managerInstance{handler: managerRuntime.Handler(), ctx: instanceContext, cancel: cancel}
	result := make(chan error, 1)
	runDone := make(chan struct{}) // Closed once Run has returned, whoever read its result.
	go func() {
		defer close(runDone)
		result <- managerRuntime.Run(instanceContext)
	}()
	// The last step added runs first: the instance leaves service and its context
	// is canceled before anything waits for it, then the transport and the storage
	// it used are closed.
	teardown.add("stop_runtime", func() {
		gate.clear(instance)
		cancel()
		<-runDone
	})
	select {
	case <-managerRuntime.Ready():
	case err := <-result:
		if err == nil {
			err = errors.New("manager stopped before becoming ready")
		}
		return &managerInstanceError{stage: "start_runtime", cause: err}
	case <-ctx.Done():
		return nil
	}
	check := func() error {
		bounded, stop := context.WithTimeout(instanceContext, 2*time.Second)
		defer stop()
		return storage.CheckOwnership(bounded)
	}
	if err := check(); err != nil {
		return &managerInstanceError{stage: "check_storage", cause: err}
	}
	gate.active.Store(instance)
	slog.Info("manager instance ready")
	interval := s.checkInterval
	if interval == 0 {
		interval = time.Second
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-instanceContext.Done():
			return &managerInstanceError{stage: "readiness_lost", cause: store.ErrOwnershipLost}
		case err := <-result:
			if err == nil {
				err = errors.New("manager stopped unexpectedly")
			}
			return &managerInstanceError{stage: "run_runtime", cause: err}
		case <-tick.C:
			if err := check(); err != nil {
				return &managerInstanceError{stage: "check_storage", cause: err}
			}
		}
	}
}

func newManagerReadinessHandler(retry time.Duration) *managerReadinessHandler {
	if retry == 0 {
		retry = 2 * time.Second
	}
	return &managerReadinessHandler{retryAfter: strconv.FormatInt(int64((retry+time.Second-1)/time.Second), 10)}
}
