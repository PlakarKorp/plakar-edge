// Command plakar-edge is a standalone, daemonized executor that enrolls against a
// plakman control plane and runs tasks forwarded to it. It depends only on the
// standard library (plus google/uuid); the wire contracts it speaks are
// duplicated in protocol.go rather than imported from plakman.
//
// Lifecycle:
//   - On first boot it enrolls with the control-plane API URL + enrollment key,
//     receiving a per-edge token which it persists under -state-dir.
//   - Thereafter it long-polls /edge/poll for work, spawns the local plaklet to
//     run each task (up to -max-parallel tasks concurrently), and streams
//     plaklet's replies back to /edge/{work}/reply.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/PlakarKorp/integrations/fs/exporter"
	_ "github.com/PlakarKorp/integrations/fs/importer"
	_ "github.com/PlakarKorp/integrations/fs/storage"
	"github.com/PlakarKorp/plaklet"
	"github.com/PlakarKorp/plaklet/mtls"
	"github.com/google/uuid"
)

// Version is the plakar-edge build version, reported to the control plane at
// enrollment for observability (not used for compatibility gating — that is the
// protocol version). Override at build time with -ldflags "-X main.Version=...".
var Version = "v1.1.7"

// Config holds everything the daemon needs at runtime.
type Config struct {
	APIURL   string
	StateDir string

	PackfilesBuildDir string
	// PlakletBin overrides the executor binary. In production it is always empty
	// — the daemon re-execs itself with the "plaklet" subcommand. It exists only
	// so tests can inject a fake plaklet; there is no CLI flag for it.
	PlakletBin string
	// PkgDir is the plaklet package base directory. Plaklet is invoked with
	// its integrations under <PkgDir>/integrations and its cache under
	// <PkgDir>/cache, matching how the control-plane executor drives plaklet.
	PkgDir   string
	PollHold time.Duration
	// MaxParallel bounds how many tasks this edge runs concurrently.
	// Values below 1 are treated as 1.
	MaxParallel int
	// Listen is the address (host:port) for the supervision HTTP server that
	// serves /health, /ready and, when enabled, /metrics. Empty disables it.
	Listen string
	// Metrics enables the node-exporter /metrics endpoint on the Listen address.
	Metrics bool
	// Tags are freeform "key=value" strings this edge self-reports on every
	// poll, letting the control plane target it by tag match. Parsed from -tags
	// and PLAKAR_EDGE_EXTRA_TAGS once at startup; changing them requires a
	// restart.
	Tags []string
	// ScriptsDir is the directory pre/post-job hook scripts are run from
	// (tasks name them in their config as hooks.pre_job / hooks.post_job).
	// Empty (the default) means no script can run: a task naming a hook fails
	// rather than running without it. Scripts are named by bare file name and
	// are never resolved outside this directory.
	ScriptsDir string
	// SSHAuthSock is the socket of the edge's own ssh-agent, passed to
	// plaklet as SSH_AUTH_SOCK so integrations can load keys into it. Empty
	// when no agent could be started; plaklet then inherits the edge's env.
	SSHAuthSock string

	ProxyListenAddr     string
	ProxyCert           tls.Certificate
	ProxyKeyFingerprint string
}

// plakletPkgDir and plakletCacheDir derive the paths plaklet expects from the
// single package base dir, mirroring executor.execArgsFromConfig.
func (c *Config) plakletPkgDir() string   { return filepath.Join(c.PkgDir, "integrations") }
func (c *Config) plakletCacheDir() string { return filepath.Join(c.PkgDir, "cache") }

// state is the persisted identity written after a successful enrollment.
type state struct {
	EdgeId string `json:"edge_id"`
	Token  string `json:"token"`
}

func (c *Config) statePath() string { return filepath.Join(c.StateDir, "edge.json") }

func loadState(c *Config) (*state, error) {
	buf, err := os.ReadFile(c.statePath())
	if err != nil {
		return nil, err
	}
	var s state
	if err := json.Unmarshal(buf, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

func saveState(c *Config, s *state) error {
	if err := os.MkdirAll(c.StateDir, 0o700); err != nil {
		return err
	}
	buf, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	// 0600: the token is a credential.
	return os.WriteFile(c.statePath(), buf, 0o600)
}

// checkStateWritable verifies that a newly enrolled identity can be persisted
// before registering it with the control plane. Checking mode bits is not
// enough here: ACLs, read-only filesystems and the effective service user can
// all make a directory unwritable despite its apparent permissions.
func checkStateWritable(c *Config) error {
	if err := os.MkdirAll(c.StateDir, 0o700); err != nil {
		return fmt.Errorf("create state directory: %w", err)
	}

	probe, err := os.CreateTemp(c.StateDir, ".edge-state-check-*")
	if err != nil {
		return fmt.Errorf("create file in state directory: %w", err)
	}
	probePath := probe.Name()
	defer os.Remove(probePath)

	if _, err := probe.WriteString("{}"); err != nil {
		_ = probe.Close()
		return fmt.Errorf("write file in state directory: %w", err)
	}
	if err := probe.Sync(); err != nil {
		_ = probe.Close()
		return fmt.Errorf("sync file in state directory: %w", err)
	}
	if err := probe.Close(); err != nil {
		return fmt.Errorf("close file in state directory: %w", err)
	}
	return nil
}

func main() {
	// plakar-edge is a multi-call binary: `plakar-edge plaklet <args>` runs the
	// embedded plaklet executor (the same code the standalone plaklet binary
	// runs). This is how the edge executes tasks — it re-execs itself with this
	// subcommand rather than shelling out to a separate binary.
	if len(os.Args) > 1 && os.Args[1] == "plaklet" {
		os.Exit(plaklet.Main(os.Args[2:]))
	}

	// Run as cached
	if len(os.Args) > 1 && os.Args[1] == "cached" {
		os.Exit(RunAsCached(os.Args[2:]))
	}

	var cfg Config
	var enrollmentKey, organizationID, poolEnrollmentKey, name, rawTags string

	flag.StringVar(&cfg.APIURL, "control-plane", "", "plakman control plane API base URL (required)")
	flag.StringVar(&enrollmentKey, "enroll", "", "enrollment key (required on first run), defaults to PLAKAR_EDGE_ENROLL_KEY if not defined.")
	flag.StringVar(&organizationID, "organization", "", "id of the organization to enroll into (required on first run), defaults to PLAKAR_EDGE_ORGANIZATION if not defined.")
	flag.StringVar(&poolEnrollmentKey, "pool-enroll", "", "edge pool enrollment key: enroll into that pool instead of an organization (first run only); excludes -enroll and -organization, defaults to PLAKAR_EDGE_POOL_ENROLL_KEY if not defined.")
	flag.StringVar(&name, "name", "", "edge name to register (defaults to hostname)")
	flag.StringVar(&cfg.StateDir, "state-dir", "/var/lib/plakar-edge", "directory for persisted edge data")
	flag.StringVar(&cfg.PackfilesBuildDir, "packfiles-build-dir", "", "directory where temporary packfiles are created (default: <state-dir>/tmp/packfiles-build)")
	flag.StringVar(&cfg.PkgDir, "pkg", "", "plaklet package base dir (default: <state-dir>/pkg)")
	flag.DurationVar(&cfg.PollHold, "poll-hold", 30*time.Second, "how long the server holds a poll open")
	flag.IntVar(&cfg.MaxParallel, "max-parallel", 5, "maximum number of tasks to run concurrently")
	flag.StringVar(&cfg.Listen, "listen", "127.0.0.1:9877", "address for the supervision HTTP server (/health, /ready, /metrics); empty disables it")
	flag.BoolVar(&cfg.Metrics, "metrics", true, "expose node-exporter metrics at /metrics on the -listen address")
	flag.StringVar(&rawTags, "tags", "", "comma-separated key=value tags to self-report to the control plane (e.g. role=ingest,env=prod); PLAKAR_EDGE_EXTRA_TAGS adds to them")
	flag.StringVar(&cfg.ScriptsDir, "scripts-dir", "", "directory containing the pre/post-job hook scripts tasks may name; empty (default) refuses every hook script")
	flag.StringVar(&cfg.ProxyListenAddr, "proxy", "", "address to listen on (enable proxy mode)")
	flag.Parse()

	cfg.Tags = edgeTags(rawTags, os.Getenv("PLAKAR_EDGE_EXTRA_TAGS"))

	if cfg.APIURL == "" {
		fatal("-control-plane is required")
	}
	poolEnrollmentKey = poolEnrollmentKeyOrEnv(poolEnrollmentKey)
	if err := checkEnrollFlags(poolEnrollmentKey, enrollmentKey, organizationID); err != nil {
		fatal("%v", err)
	}

	// Default the package dir under the state dir, and make it absolute so the
	// dir the daemon fetches into is the same one the spawned plaklet loads from
	// regardless of working directory.
	if cfg.PkgDir == "" {
		cfg.PkgDir = filepath.Join(cfg.StateDir, "pkg")
	}
	if abs, err := filepath.Abs(cfg.PkgDir); err == nil {
		cfg.PkgDir = abs
	}

	if cfg.PackfilesBuildDir == "" {
		cfg.PackfilesBuildDir = filepath.Join(cfg.StateDir, "tmp", "packfiles-build")
	}
	if abs, err := filepath.Abs(cfg.PackfilesBuildDir); err == nil {
		cfg.PackfilesBuildDir = abs
	}

	// Same reasoning for the scripts dir: hook scripts must resolve to the
	// directory the operator named regardless of the daemon's working
	// directory when a work item arrives.
	if cfg.ScriptsDir != "" {
		if abs, err := filepath.Abs(cfg.ScriptsDir); err == nil {
			cfg.ScriptsDir = abs
		}
	}

	// Generate cert and key fingerprint
	cert, keyfp, err := mtls.Gencert()
	if err != nil {
		fatal("failed to run generate certificate: %v", err)
	}
	cfg.ProxyCert = cert
	cfg.ProxyKeyFingerprint = mtls.Fingerprint(keyfp)

	hostname, _ := os.Hostname()
	if name == "" {
		name = hostname
	}

	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := startCached(rootCtx, cfg.plakletCacheDir(), cfg.plakletPkgDir()); err != nil {
		fatal("failed to run cached: %v", err)
	}

	// Bring up the supervision + metrics server early so /health answers while
	// the edge is still enrolling. It reports live immediately and flips to
	// ready once the poll loop starts.
	hlth, shutdownServer := startServer(rootCtx, serverConfig{Addr: cfg.Listen, Metrics: cfg.Metrics})
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownServer(shutCtx)
	}()

	clt := NewClient(cfg.APIURL)

	// Load a persisted identity, or enroll if this is the first boot.
	st, err := loadState(&cfg)
	switch {
	case err == nil:
		log.Printf("resuming as edge %s", st.EdgeId)
	case os.IsNotExist(err) && poolEnrollmentKey != "":
		if err := checkStateWritable(&cfg); err != nil {
			fatal("state directory %q is not writable: %v", cfg.StateDir, err)
		}
		st = enroll(rootCtx, &cfg, fmt.Sprintf("%q into an edge pool", name),
			enrollIntoPool(clt, poolEnrollmentKey, name, hostname))
		if st == nil {
			return // context canceled during enrollment (SIGTERM)
		}
	case os.IsNotExist(err):
		if enrollmentKey == "" {
			p, ok := os.LookupEnv("PLAKAR_EDGE_ENROLL_KEY")
			if !ok {
				fatal("no persisted identity and neither of -enroll" +
					" or PLAKAR_EDGE_ENROLL_KEY were provided")
			}

			enrollmentKey = p
		}
		// An enrollment key belongs to one organization, but the edge names it
		// rather than letting the control plane look it up: that lookup would
		// put the secret in a query and lose the constant-time compare.
		if organizationID == "" {
			p, ok := os.LookupEnv("PLAKAR_EDGE_ORGANIZATION")
			if !ok {
				fatal("no persisted identity and neither of -organization" +
					" or PLAKAR_EDGE_ORGANIZATION were provided")
			}

			organizationID = p
		}
		// Parsed here rather than sent as typed: a malformed id is a startup
		// error naming the flag, not a 400 after a round trip that reads as the
		// key being wrong.
		orgID, err := uuid.Parse(organizationID)
		if err != nil {
			fatal("-organization is not a valid id: %v", err)
		}
		// Enrollment creates the edge remotely. Prove first that its returned
		// identity can be saved locally, otherwise a restart would enroll again
		// and hit a name conflict for the edge it just created.
		if err := checkStateWritable(&cfg); err != nil {
			fatal("state directory %q is not writable: %v", cfg.StateDir, err)
		}
		st = enroll(rootCtx, &cfg, fmt.Sprintf("%q into organization %s", name, orgID),
			enrollIntoOrganization(clt, orgID, enrollmentKey, name, hostname))
		if st == nil {
			return // context canceled during enrollment (SIGTERM)
		}
	default:
		fatal("failed to read state: %v", err)
	}

	if err := os.MkdirAll(cfg.PackfilesBuildDir, 0o700); err != nil {
		fatal("failed to create %s: %v", cfg.PackfilesBuildDir, err)
	}

	clt.SetToken(st.Token)

	if cfg.ProxyListenAddr != "" {
		shutdownProxy, err := startProxy(&cfg, clt)
		if err != nil {
			fatal("failed to start proxy: %v", err)
		}
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = shutdownProxy(ctx)
		}()
	}

	// Not fatal: only tasks that hand the integration a private key need
	// it, and the edge should keep serving every other task.
	if sock, err := startSSHAgent(rootCtx); err != nil {
		log.Printf("warning: no ssh-agent, tasks using an ssh private key will fail: %v", err)
	} else {
		cfg.SSHAuthSock = sock
	}

	thePkgManager, err = NewPkgManager(&cfg, clt)
	if err != nil {
		fatal("failed to setup pkg manager: %v", err)
	}

	// Enrolled and about to poll: the edge is ready to be dispatched work.
	hlth.setReady(true)

	log.Printf("edge %s online, polling %s", st.EdgeId, cfg.APIURL)
	pollLoop(rootCtx, clt, &cfg)
	hlth.setReady(false)
	log.Printf("edge %s shutting down", st.EdgeId)
}

// poolEnrollmentKeyOrEnv falls back to PLAKAR_EDGE_POOL_ENROLL_KEY when
// -pool-enroll is not given.
func poolEnrollmentKeyOrEnv(flagValue string) string {
	if flagValue != "" {
		return flagValue
	}
	return os.Getenv("PLAKAR_EDGE_POOL_ENROLL_KEY")
}

// checkEnrollFlags rejects -pool-enroll alongside -enroll or -organization: the
// pool decides the organization, so either would be ignored.
func checkEnrollFlags(poolKey, key, organization string) error {
	if poolKey == "" {
		return nil
	}
	if key != "" {
		return errors.New("-pool-enroll (or PLAKAR_EDGE_POOL_ENROLL_KEY) and -enroll are mutually exclusive")
	}
	if organization != "" {
		return errors.New("-pool-enroll (or PLAKAR_EDGE_POOL_ENROLL_KEY) and -organization are mutually exclusive")
	}
	return nil
}

func enrollIntoOrganization(clt *Client, orgID uuid.UUID, key, name, hostname string) func(context.Context) (*EnrollResponse, error) {
	return func(ctx context.Context) (*EnrollResponse, error) {
		return clt.Enroll(ctx, EnrollRequest{
			OrganizationID:  orgID,
			EnrollmentKey:   key,
			Name:            name,
			Hostname:        hostname,
			ProtocolVersion: EdgeProtocolVersion,
			EdgeVersion:     Version,
			SystemInfo:      gatherSystemInfo(),
		})
	}
}

func enrollIntoPool(clt *Client, key, name, hostname string) func(context.Context) (*EnrollResponse, error) {
	return func(ctx context.Context) (*EnrollResponse, error) {
		return clt.EnrollIntoPool(ctx, PoolEnrollRequest{
			EnrollmentKey:   key,
			Name:            name,
			Hostname:        hostname,
			ProtocolVersion: EdgeProtocolVersion,
			EdgeVersion:     Version,
			SystemInfo:      gatherSystemInfo(),
		})
	}
}

// enrollRetryDelay is how long enrollment waits between attempts when the
// control plane is unreachable or erroring transiently. A var (not const) so
// tests can shorten it.
var enrollRetryDelay = 5 * time.Second

// enroll registers this edge, retrying on transient failures (network errors,
// 5xx) until it succeeds or the context is canceled. A definitive rejection
// (4xx — e.g. a wrong/absent enrollment key) is fatal: retrying it is pointless.
// Returns nil only if the context is canceled before enrollment succeeds.
// send makes one attempt; into describes what is joined, for the log.
func enroll(ctx context.Context, cfg *Config, into string, send func(context.Context) (*EnrollResponse, error)) *state {
	for {
		if ctx.Err() != nil {
			return nil
		}
		log.Printf("enrolling %s against %s (protocol v%d)", into, cfg.APIURL, EdgeProtocolVersion)
		resp, err := send(ctx)
		if err != nil {
			// A 4xx is a definitive rejection (bad key, name taken, bad
			// request): retrying it will never succeed, so exit fatally.
			var he *HTTPError
			if errors.As(err, &he) && he.Status >= 400 && he.Status < 500 {
				if he.Status == http.StatusConflict {
					fatal("enrollment rejected: %v; choose a different -name or remove the existing edge", err)
				}
				fatal("enrollment rejected: %v", err)
			}
			// Otherwise transient (control plane down/starting, 5xx, network):
			// back off and retry.
			log.Printf("enrollment failed: %v (retrying in %s)", err, enrollRetryDelay)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(enrollRetryDelay):
			}
			continue
		}

		if !resp.Supported {
			log.Printf("WARNING: control plane protocol is v%d, this edge speaks v%d; "+
				"the control plane will not dispatch work until this edge is upgraded",
				resp.ProtocolVersion, EdgeProtocolVersion)
		}
		st := &state{EdgeId: resp.EdgeId.String(), Token: resp.Token}
		if err := saveState(cfg, st); err != nil {
			fatal("failed to persist identity: %v", err)
		}
		log.Printf("enrolled as edge %s", st.EdgeId)
		return st
	}
}

var pollInterrupted = errors.New("poll interrupted")

// pollLoop long-polls the control plane and dispatches work until ctx is
// canceled. Each poll reports the free slots (cfg.MaxParallel minus running
// works); the server sends no new work when there are none, but can still
// send a "cancel" for a running one. Each work runs on its own goroutine with
// its own context, so it can be canceled individually. On shutdown the loop
// waits for running works. Transient poll errors back off briefly.
func pollLoop(ctx context.Context, clt *Client, cfg *Config) {
	const backoff = 5 * time.Second
	hostname, _ := os.Hostname()
	poll := PollRequest{
		ProtocolVersion: EdgeProtocolVersion,
		Edge: EdgeInfo{
			Version:    Version,
			Hostname:   hostname,
			SystemInfo: gatherSystemInfo(),
			Tags:       cfg.Tags,
		},
	}

	poll.Roles.Executor.Enabled = true
	if cfg.ProxyListenAddr != "" {
		poll.Roles.Proxy.Enabled = true
		poll.Roles.Proxy.Fingerprint = cfg.ProxyKeyFingerprint
		poll.Roles.Proxy.Endpoints = []string{cfg.ProxyListenAddr}
	}

	var slots atomic.Int64
	var mu sync.Mutex
	cancels := map[uuid.UUID]func(){}
	var wg sync.WaitGroup
	defer wg.Wait()

	slots.Store(int64(max(cfg.MaxParallel, 1)))

	// interruptPoll cancels the poll in flight, if any. It is set, and the
	// slots it reports read, under mu, so a work ending while a poll is being
	// prepared cannot be missed.
	var interruptPoll context.CancelCauseFunc

	for {
		if ctx.Err() != nil {
			return
		}

		pollCtx, pollCancel := context.WithCancelCause(ctx)
		mu.Lock()
		poll.Roles.Executor.Slots = int(slots.Load())
		interruptPoll = pollCancel
		mu.Unlock()
		res, err := clt.Poll(pollCtx, cfg.PollHold, poll)
		mu.Lock()
		interruptPoll = nil
		mu.Unlock()
		pollCancel(nil)
		if err != nil && errors.Is(context.Cause(pollCtx), pollInterrupted) {
			// A work ended and freed a slot: poll again with it.
			continue
		}

		if err != nil {
			if ctx.Err() != nil {
				return
			}
			// A 401/403 means our saved token isn't valid for this control
			// plane — typically a stale state file pointed at a different or
			// rebuilt plakman. Retrying can never fix it, so fail loudly and
			// tell the operator to re-enroll rather than spinning forever.
			if isUnauthorizedError(err) {
				fatal("control plane rejected our identity (%v); the saved token is invalid for %s. "+
					"Re-enroll: remove the state dir (%s) and pass -enroll <key> or -pool-enroll <key>.", err, cfg.APIURL, cfg.StateDir)
			}
			log.Printf("poll error: %v (retrying in %s)", err, backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			continue
		}
		if res == nil {
			continue // no work; poll again
		}

		switch res.Type {
		case PollWorkItem:
		case PollIdle:
			continue
		default:
			log.Printf("poll: unknown response type %q", res.Type)
			continue
		}

		item := &res.WorkItem

		if item.Op == "cancel" {
			mu.Lock()
			cancel, found := cancels[item.WorkId]
			delete(cancels, item.WorkId)
			mu.Unlock()
			if found {
				log.Printf("canceling work %s", item.WorkId)
				cancel()
			} else {
				log.Printf("cancel for unknown work %s", item.WorkId)
			}
			continue
		}

		slots.Add(-1)
		newCtx, cancel := context.WithCancel(ctx)
		mu.Lock()
		cancels[item.WorkId] = cancel
		mu.Unlock()
		wg.Go(func() {
			runWork(newCtx, clt, cfg, item)
			mu.Lock()
			cancel, found := cancels[item.WorkId]
			delete(cancels, item.WorkId)
			mu.Unlock()
			if found {
				cancel()
			}
			// If the current number is 0, interrupt the current poll so that the next
			// call has a non-zero slot.
			mu.Lock()
			if slots.Add(1) == 1 && interruptPoll != nil {
				interruptPoll(pollInterrupted)
			}
			mu.Unlock()
		})
	}
}

// isUnauthorizedError reports whether err is an HTTP 401/403 from the control
// plane — i.e. our bearer token was rejected. Distinct from a transient error
// (5xx, network) because it can never succeed on retry: the token is wrong for
// this control plane and the operator must re-enroll.
func isUnauthorizedError(err error) bool {
	var he *HTTPError
	return errors.As(err, &he) &&
		(he.Status == http.StatusUnauthorized || he.Status == http.StatusForbidden)
}

func fatal(format string, args ...any) {
	log.Printf(format, args...)
	os.Exit(1)
}
