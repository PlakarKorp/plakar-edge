package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/PlakarKorp/pkg"
	"github.com/PlakarKorp/plaklet"
	"github.com/PlakarKorp/plaklet/mtls"
	"github.com/google/uuid"
)

const postHookTimeout = time.Minute
const terminateTimeout = time.Minute

type keepalive struct {
	c  chan struct{}
	wg sync.WaitGroup
}

func keepAlive(cb func()) *keepalive {
	var k keepalive
	k.c = make(chan struct{})
	k.wg.Go(func() {
		cb()
		select {
		case <-time.After(15 * time.Second):
			cb()
		case <-k.c:
		}
	})
	return &k
}

func (k *keepalive) Stop() {
	close(k.c)
	k.wg.Wait()
}

// runWork executes one work item by spawning the local plaklet, feeding it the
// ExecPayload on stdin and forwarding every ExecReply it emits back to the
// control plane, wrapped in the pre/post-job hook scripts the task may name.
// It always sends exactly one terminal reply (success or failure) so the
// forwarder on the control-plane side unblocks.
func runWork(ctx context.Context, clt *Client, cfg *Config, item *WorkItem) {
	start := time.Now()
	log.Printf("work %s (%s) started", item.WorkId, item.Op)

	// One output log for the whole work: both hooks and plaklet write to it.
	// It is closed before the terminal reply, since the control plane drops
	// replies for a finished work item.
	logs := newLogStreamer(ctx, clt, item.WorkId, time.Second)
	defer logs.Close()

	fail := func(err error) {
		logs.Close()
		log.Printf("work %s (%s) failed after %s: %v", item.WorkId, item.Op, time.Since(start), err)
		_ = clt.Reply(ctx, item.WorkId, plaklet.ExecReply{Type: plaklet.ReplyFailure, Message: err.Error()})
	}

	keepalivecb := func(msg string) func() {
		return func() {
			clt.Reply(ctx, item.WorkId, plaklet.ExecReply{Type: plaklet.ReplyInfo, Message: msg})
		}
	}

	// Make sure the connector packages this work item needs are present, fetching
	// any that are missing through the control-plane proxy.
	k := keepAlive(keepalivecb("fetching packages..."))
	err := ensurePackages(ctx, item)
	k.Stop()
	if err != nil {
		fail(err)
		return
	}

	// The pre-job hook exists so the job does not run without it (quiesce a
	// database, mount a snapshot): a failure aborts the work before plaklet
	// starts, and the post-job hook is not run -- there is nothing to undo.
	k = keepAlive(keepalivecb("running pre-hook..."))
	err = runHook(ctx, cfg, item, "pre_job", logs)
	k.Stop()
	if err != nil {
		fail(fmt.Errorf("pre-job hook: %w", err))
		return
	}

	// spawnPlaklet holds plaklet's terminal reply back instead of forwarding
	// it, so the post-job hook runs -- and can still fail the work -- before
	// the control plane is told the work is over.
	terminal, plakletErr := spawnPlaklet(ctx, clt, cfg, item, logs)

	postCtx, postCancel := context.WithTimeout(context.WithoutCancel(ctx), postHookTimeout)
	defer postCancel()

	// The post-job hook is the pre-job hook's undo: once the pre-job hook ran,
	// it runs whether plaklet succeeded, failed or died.
	var postErr error
	k = keepAlive(keepalivecb("running post-hook..."))
	err = runHook(postCtx, cfg, item, "post_job", logs)
	k.Stop()
	if err != nil {
		postErr = fmt.Errorf("post-job hook: %w", err)
	}
	logs.Close()

	if plakletErr != nil {
		if postErr != nil {
			log.Printf("work %s: %v", item.WorkId, postErr)
			forwardReply(ctx, clt, item.WorkId, plaklet.ExecReply{Type: plaklet.ReplyError, Message: postErr.Error()})
		}
		fail(plakletErr)
		return
	}

	// Plaklet succeeded but its cleanup did not: the work failed -- a frozen
	// database left frozen is not a success. The report/state plaklet
	// produced still ride along, the backup itself is real.
	if terminal.Type == plaklet.ReplySuccess && postErr != nil {
		log.Printf("work %s (%s) failed after %s: %v", item.WorkId, item.Op, time.Since(start), postErr)
		_ = clt.Reply(ctx, item.WorkId, plaklet.ExecReply{
			Type:    plaklet.ReplyFailure,
			Message: postErr.Error(),
			Report:  terminal.Report,
			State:   terminal.State,
		})
		return
	}

	// The work already failed on its own; the post-hook failure is reported
	// alongside, not as a second terminal.
	if postErr != nil {
		log.Printf("work %s: %v", item.WorkId, postErr)
		forwardReply(ctx, clt, item.WorkId, plaklet.ExecReply{Type: plaklet.ReplyError, Message: postErr.Error()})
	}

	forwardReply(ctx, clt, item.WorkId, *terminal)
	if terminal.Type == plaklet.ReplySuccess {
		log.Printf("work %s (%s) succeeded in %s", item.WorkId, item.Op, time.Since(start))
	} else {
		log.Printf("work %s (%s) failed after %s: %s", item.WorkId, item.Op, time.Since(start), terminal.Message)
	}
}

// ensurePackages fetches, through the control-plane proxy, any connector package
// named by the work item's source/target that is not already present in the
// edge's integrations dir. Packages are cached there and reused across runs.
func ensurePackages(ctx context.Context, item *WorkItem) error {
	seen := map[string]bool{}
	for _, conf := range []*plaklet.Configuration{item.Source, item.Target} {
		if conf == nil || conf.Integration.Name == "" {
			continue
		}

		p := pkg.Package{
			Name:            conf.Integration.Name,
			Version:         conf.Integration.Version,
			Architecture:    runtime.GOARCH,
			OperatingSystem: runtime.GOOS,
		}

		if err := p.Validate(); err != nil {
			return fmt.Errorf("received invalid package: %w", err)
		}

		key := p.Name + "@" + p.Version
		if seen[key] {
			continue
		}
		seen[key] = true

		found, err := thePkgManager.HasPackage(p)
		if err != nil {
			return fmt.Errorf("failed to check package %s: %w", key, err)
		}
		if found {
			continue
		}

		log.Printf("fetching connector package %s (%s/%s) via control plane", key, runtime.GOOS, runtime.GOARCH)
		if err := thePkgManager.InstallPackage(ctx, p); err != nil {
			return fmt.Errorf("failed to fetch package %s: %w", key, err)
		}
		log.Printf("installed %s", key)
	}
	return nil
}

// spawnPlaklet runs plaklet on the work item, forwarding its non-terminal
// replies to the control plane as they stream. The terminal reply
// (success/failure) is NOT forwarded: it is returned to the caller, who sends
// it after the post-job hook has had its say. A nil reply with a non-nil error
// means plaklet died without a result and the caller must synthesize the
// terminal failure. Plaklet's stderr goes to logs.
func spawnPlaklet(ctx context.Context, clt *Client, cfg *Config, item *WorkItem, logs io.Writer) (*plaklet.ExecReply, error) {
	plakletArgs := []string{"-pkg", cfg.plakletPkgDir(), "-cache", cfg.plakletCacheDir(), "-quiet"}

	runArgs := make(map[string]string)

	pemcrt, pemkey, err := mtls.CertificateToPEM(cfg.ProxyCert)
	if err != nil {
		return nil, fmt.Errorf("Failed to format private key: %w", err)
	}
	runArgs[plaklet.ArgCertificate] = pemcrt
	runArgs[plaklet.ArgPrivateKey] = pemkey

	// Honor the task's execution limits (set on the scheduler task as
	// exec.cpu / exec.concurrency and flowed through in TaskConfig). Without
	// this the edge's plaklet always ran at its default (NumCPU) concurrency,
	// ignoring the task setting — which can OOM on large sources.
	if v := item.TaskConfig["exec.cpu"]; v != "" {
		plakletArgs = append(plakletArgs, "-cpu", v)
	}
	if v := item.TaskConfig["exec.concurrency"]; v != "" {
		plakletArgs = append(plakletArgs, "-concurrency", v)
	}

	// Default path: re-exec this same binary with the "plaklet" subcommand, so
	// the embedded executor runs. Only use an external binary if -plaklet-bin was
	// set explicitly.
	name := cfg.PlakletBin
	var args []string
	if name == "" {
		self, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("cannot locate own executable to run plaklet: %w", err)
		}
		name = self
		args = append([]string{"plaklet"}, plakletArgs...)
	} else {
		args = plakletArgs
	}

	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Cancel = func() error {
		return cmd.Process.Signal(syscall.SIGTERM)
	}
	cmd.Stderr = logs
	cmd.Env = append(os.Environ(), "PACKFILES_BUILD_DIR="+cfg.PackfilesBuildDir)
	if cfg.SSHAuthSock != "" {
		cmd.Env = append(cmd.Env, "SSH_AUTH_SOCK="+cfg.SSHAuthSock)
	}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		stdin.Close()
		return nil, err
	}

	if err := cmd.Start(); err != nil {
		stdin.Close()
		stdout.Close()
		return nil, fmt.Errorf("failed to start plaklet: %w", err)
	}

	payload := plaklet.ExecPayload{
		Args:       runArgs,
		Op:         item.Op,
		TaskConfig: item.TaskConfig,
		Source:     item.Source,
		Target:     item.Target,
	}
	if err := json.NewEncoder(stdin).Encode(&payload); err != nil {
		stdin.Close()
		_ = cmd.Wait()
		return nil, fmt.Errorf("failed to send payload to plaklet: %w", err)
	}
	stdin.Close()

	procAwaited := make(chan struct{})
	go func() {
		select {
		case <-procAwaited:
			// Process exited normally, just return.
			return
		case <-ctx.Done():
			// Cancelled requested, force kill after a grace delay.
		}

		select {
		case <-procAwaited:
			// Process terminated correctly, just return.
			return
		case <-time.After(terminateTimeout):
			log.Printf("work %s: grace period expired, killing process", item.WorkId)
			err := cmd.Process.Kill()
			if err != nil {
				log.Printf("work %s: kill failed: %s", item.WorkId, err)
			}
		}
	}()

	// Pump plaklet's reply stream to the control plane, holding the terminal
	// reply (success/failure) back for the caller.
	var terminal *plaklet.ExecReply
	dec := json.NewDecoder(stdout)
	for {
		var r plaklet.ExecReply
		if err := dec.Decode(&r); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			log.Printf("work %s: decode plaklet reply: %v", item.WorkId, err)
			break
		}
		if (r.Type == plaklet.ReplySuccess || r.Type == plaklet.ReplyFailure) && terminal == nil {
			terminal = &r
			continue
		}
		forwardReply(ctx, clt, item.WorkId, r)
	}

	waitErr := cmd.Wait()
	close(procAwaited)

	// If plaklet died without a terminal reply, report a failure so the
	// control plane doesn't hang waiting on the work.
	if terminal == nil {
		msg := "plaklet exited without a result"
		if waitErr != nil {
			msg = fmt.Sprintf("plaklet exited abnormally: %v", waitErr)
		}
		return nil, errors.New(msg)
	}
	return terminal, nil
}

// forwardReply relays a single plaklet ExecReply to the control plane as an edge
// Reply. The report/state raw JSON is passed through untouched.
func forwardReply(ctx context.Context, clt *Client, workID uuid.UUID, r plaklet.ExecReply) {
	if err := clt.Reply(ctx, workID, r); err != nil {
		log.Printf("work %s: failed to forward reply %q: %v", workID, r.Type, err)
		switch r.Type {
		case plaklet.ReplyInfo, plaklet.ReplyWarning, plaklet.ReplyError:
			log.Printf("work %s: %s: %s", workID, r.Type, r.Message)
		}
	}
}
