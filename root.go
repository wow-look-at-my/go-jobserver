// commands holds one constructor per subcommand.

package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/wow-look-at-my/go-jobserver/jobserver"
)

// commands holds one constructor per subcommand. Each command file adds its own in init.
var commands []func(*globals) *cobra.Command

// register adds a subcommand constructor to the tree.
func register(f func(*globals) *cobra.Command) { commands = append(commands, f) }

// globals are the flags every command accepts.
type globals struct {
	flags    *pflag.FlagSet
	dir      string
	http     string
	socket   string
	spool    string
	ipc      bool
	jobs     int
	budget   float64
	cost     float64
	sample   time.Duration
	noCPU    bool
	statsURL string
	noHTTP   bool
	noSocket bool
	noSpool  bool
}

// newRootCmd builds the whole command tree.
func newRootCmd() *cobra.Command {
	g := &globals{}
	root := &cobra.Command{
		Use:   "go-jobserver",
		Short: "Run a queue of jobs with dependencies",
		Long: `go-jobserver runs a queue of jobs with dependencies.

"go-jobserver run" starts the daemon. The other commands talk to it over its
file socket, or over its go-ipc service when the socket is off.`,
		SilenceUsage:      true,
		SilenceErrors:     true,
		PersistentPreRunE: func(*cobra.Command, []string) error { return g.validate() },
	}
	root.CompletionOptions.HiddenDefaultCmd = true
	def := jobserver.DefaultConfig(jobserver.DefaultDir())
	f := root.PersistentFlags()
	g.flags = f
	f.StringVar(&g.dir, "dir", def.Dir, "server directory")
	f.StringVar(&g.http, "http", def.HTTPAddr, "dashboard address for the daemon")
	f.StringVar(&g.socket, "socket", "", "file socket for the daemon (default DIR/go-jobserver.sock)")
	f.StringVar(&g.spool, "spool", "", "spool directory to watch (default DIR/spool)")
	f.BoolVar(&g.ipc, "ipc", true, "serve the go-ipc service")
	f.IntVarP(&g.jobs, "jobs", "j", def.MaxConcurrent, "how many jobs may run at once (0 means unlimited)")
	f.Float64Var(&g.budget, "budget", def.CPUBudget, "how many CPUs the running jobs may use together")
	f.Float64Var(&g.cost, "cost", def.DefaultCost, "CPU cost assumed for a job that declares none")
	f.DurationVar(&g.sample, "sample", def.SampleInterval, "how often CPU use is sampled")
	f.BoolVar(&g.noCPU, "no-cpu", false, "do not sample CPU use or throttle anything")
	f.StringVar(&g.statsURL, "stats-url", "", "read the host load from a simple-stats-api (default: this host's /proc/stat)")
	f.BoolVar(&g.noHTTP, "no-http", false, "do not serve the dashboard")
	f.BoolVar(&g.noSocket, "no-socket", false, "do not serve the file socket")
	f.BoolVar(&g.noSpool, "no-spool", false, "do not watch a spool directory")
	for _, newCmd := range commands {
		root.AddCommand(newCmd(g))
	}
	return root
}

func (g *globals) validate() error {
	if g.flags == nil {
		return nil
	}
	if g.flags.Changed("jobs") && g.jobs < 0 {
		return fmt.Errorf("--jobs must not be negative: %d", g.jobs)
	}
	if g.flags.Changed("budget") && (math.IsNaN(g.budget) || math.IsInf(g.budget, 0) || g.budget < 0) {
		return fmt.Errorf("--budget must be a finite non-negative number: %v", g.budget)
	}
	if g.flags.Changed("cost") && (math.IsNaN(g.cost) || math.IsInf(g.cost, 0) || g.cost < 0) {
		return fmt.Errorf("--cost must be a finite non-negative number: %v", g.cost)
	}
	if g.flags.Changed("sample") && g.sample <= 0 {
		return fmt.Errorf("--sample must be positive: %s", g.sample)
	}
	return nil
}

func (g *globals) changed(name string) bool {
	return g.flags != nil && g.flags.Changed(name)
}

// config turns the flags into a server configuration.
func (g *globals) config() jobserver.Config {
	dir := g.dir
	if dir == "" {
		dir = jobserver.DefaultDir()
	}
	cfg := jobserver.DefaultConfig(dir)
	if g.http != "" {
		cfg.HTTPAddr = g.http
	}
	if g.noHTTP {
		cfg.HTTPAddr = ""
	}
	if g.socket != "" {
		cfg.UnixSocket = g.socket
	}
	if g.noSocket {
		cfg.UnixSocket = ""
	}
	if g.changed("jobs") || g.jobs > 0 {
		cfg.MaxConcurrent = g.jobs
	}
	if g.changed("budget") || g.budget > 0 {
		cfg.CPUBudget = g.budget
	}
	if g.changed("cost") || g.cost > 0 {
		cfg.DefaultCost = g.cost
	}
	if g.changed("sample") || g.sample > 0 {
		cfg.SampleInterval = g.sample
	}
	cfg.DisableCPU = g.noCPU
	cfg.StatsURL = g.statsURL
	cfg.IPC = g.ipc
	return cfg
}

// spoolDir is the spool directory for these flags. It is empty with --no-spool.
func (g *globals) spoolDir(cfg jobserver.Config) string {
	switch {
	case g.noSpool:
		return ""
	case g.spool != "":
		return g.spool
	}
	return filepath.Join(cfg.Dir, "spool")
}

// client dials the daemon for these flags.
func client(g *globals) (*jobserver.Client, context.Context, context.CancelFunc, error) {
	ctx, cancel := context.WithCancel(context.Background())
	c, err := jobserver.Dial(ctx, g.config())
	if err != nil {
		cancel()
		return nil, nil, nil, err
	}
	return c, ctx, cancel, nil
}

// do sends one request to the daemon and fails on a refusal.
func do(g *globals, req jobserver.Request) (jobserver.Response, error) {
	c, ctx, cancel, err := client(g)
	if err != nil {
		return jobserver.Response{}, err
	}
	defer cancel()
	defer c.Close()
	resp, err := c.Do(ctx, req)
	if err != nil {
		return resp, err
	}
	if !resp.OK {
		return resp, errors.New(resp.Error)
	}
	return resp, nil
}
