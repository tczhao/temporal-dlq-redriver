package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/admin"
	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"github.com/tczhao/temporal-dlq-redriver/internal/telemetry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// version is set at release with -ldflags "-X main.version=vX.Y.Z".
var version = "dev"

// buildVersion prefers the release's ldflags version, then the module version
// Go records: the tag for go install, or a commit-based version for a build
// from a git checkout.
func buildVersion(ldflags string, info *debug.BuildInfo) string {
	if ldflags != "dev" || info == nil || !strings.HasPrefix(info.Main.Version, "v") {
		return ldflags
	}
	return info.Main.Version
}

type config struct {
	admin         admin.Options
	mode          string
	lane          lane.Config
	batchSize     int
	metricsAddr   string
	allowUntested bool
	category      int
	through       int64
	write         bool
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := cli(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "temporal-dlq-redriver:", err)
		os.Exit(1)
	}
}

func cli(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("want a command: run, plan or drain")
	}
	command := args[0]
	switch command {
	case "run", "plan", "drain":
	default:
		return fmt.Errorf("unknown command %q, want run, plan or drain", command)
	}
	c, err := parse(command, args[1:], stderr)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	mode := c.mode
	switch command {
	case "plan":
		mode = "dry-run"
	case "drain":
		mode = "drain"
	}
	info, _ := debug.ReadBuildInfo()
	tel := telemetry.New(telemetry.NewLogger(stdout), mode, buildVersion(version, info))
	cc, err := admin.Dial(c.admin, grpc.WithChainUnaryInterceptor(count(tel)))
	if err != nil {
		return err
	}
	defer cc.Close()
	r := admin.NewReader(cc)
	if command == "plan" {
		return plan(ctx, r, c, tel, wall{})
	}
	if command == "drain" {
		return drain(ctx, r, writer(cc, c.batchSize, c.write), c, tel, wall{})
	}
	return run(ctx, r, writer(cc, c.batchSize, c.mode == "auto"), c, tel, wall{})
}

func writer(cc *grpc.ClientConn, batchSize int, writes bool) lane.Writer {
	if !writes {
		return nil
	}
	return admin.NewWriter(cc, batchSize)
}

func count(tel *telemetry.Telemetry) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := invoker(ctx, method, req, reply, cc, opts...)
		tel.AdminCall(path.Base(method), status.Code(err))
		return err
	}
}

// parse registers every lane flag for every command, so plan and drain can run
// with the lane's own arguments; --mode never makes either write.
func parse(command string, args []string, stderr io.Writer) (config, error) {
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	fs.SetOutput(stderr)
	var c config
	define(fs, &c)
	if command == "drain" {
		fs.IntVar(&c.category, "category", 0, "the queue to drain: 1 transfer, 2 timer or 4 visibility")
		fs.Int64Var(&c.through, "through", -1, "the last message ID to merge; above the queue's last ID it is clamped to it")
		fs.BoolVar(&c.write, "write", false, "merge; without it, print the plan")
	}
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	// The flag package reads `--write false` as `--write` and stops at the
	// stray argument, dropping every flag after it.
	if fs.NArg() > 0 {
		return config{}, fmt.Errorf("unexpected argument %q: only flags are taken, and an on/off flag takes its value as --flag=false", fs.Arg(0))
	}
	if err := validate(command, c); err != nil {
		return config{}, err
	}
	return c, nil
}

func define(fs *flag.FlagSet, c *config) {
	fs.StringVar(&c.admin.Address, "address", "", "host:port of a frontend that serves AdminService")
	fs.StringVar(&c.admin.TLSCA, "tls-ca", "", "CA bundle that verifies the server; the system roots when unset")
	fs.StringVar(&c.admin.TLSCert, "tls-cert", "", "client certificate for mTLS")
	fs.StringVar(&c.admin.TLSKey, "tls-key", "", "client key for mTLS")
	fs.StringVar(&c.admin.TLSServerName, "tls-server-name", "", "the name to verify, when it differs from the address")
	fs.StringVar(&c.admin.TokenFile, "token-file", "", "a bearer token, sent as authorization: Bearer <token>")
	fs.BoolVar(&c.admin.Insecure, "insecure", false, "plaintext; the only way to turn TLS off")
	fs.StringVar(&c.mode, "mode", "dry-run", "dry-run or auto; plan never writes")
	fs.DurationVar(&c.lane.Tick, "tick", 30*time.Second, "one cadence for everything")
	fs.DurationVar(&c.lane.Cutoff, "cutoff", 6*time.Hour, "age past which a non-exempt row goes to a person")
	fs.DurationVar(&c.lane.Quiet, "quiet", 10*time.Minute, "no new park in the queue for this long; also the guard stability window and the access hold after a denied write")
	fs.IntVar(&c.lane.JobRows, "job-rows", 500, "rows per merge job")
	fs.IntVar(&c.batchSize, "batch-size", 25, "server BatchSize per job")
	fs.DurationVar(&c.lane.JobDeadline, "job-deadline", 5*time.Minute, "from the later of the job's start and our first successful Describe to CancelDLQJob")
	fs.IntVar(&c.lane.CleanupRows, "cleanup-rows", 100, "most DELETE_HISTORY_EVENT rows per job")
	fs.DurationVar(&c.lane.CleanupPause, "cleanup-pause", 5*time.Minute, "the pace hold after a job holding such rows, whatever its outcome")
	fs.DurationVar(&c.lane.RepeatWindow, "repeat-window", 24*time.Hour, "how long after our action a park counts as a repeat")
	fs.DurationVar(&c.lane.SlowRead, "slow-read", time.Second, "a Reader call slower than this holds lane actions for the quiet window")
	fs.DurationVar(&c.lane.Poll, "poll", 5*time.Second, "DescribeDLQJob interval while a job runs")
	fs.StringVar(&c.metricsAddr, "metrics-addr", ":9090", "where /metrics listens")
	fs.BoolVar(&c.allowUntested, "allow-untested-version", false, "allow writes on a server version outside the tested range")
}

func validate(command string, c config) error {
	draining := command == "drain"
	checks := []struct {
		flag string
		ok   bool
		want string
	}{
		{"address", c.admin.Address != "", "is required"},
		{"mode", c.mode == "dry-run" || c.mode == "auto", "must be dry-run or auto"},
		{"job-rows", c.lane.JobRows >= 1, "must be at least 1"},
		{"cleanup-rows", c.lane.CleanupRows >= 1, "must be at least 1"},
		{"batch-size", c.batchSize >= 1 && c.batchSize <= 1000, "must be 1 to 1000, the server's limit"},
		{"tick", c.lane.Tick > 0, "must be above 0"},
		{"cutoff", c.lane.Cutoff > 0, "must be above 0"},
		{"quiet", c.lane.Quiet > 0, "must be above 0"},
		{"job-deadline", c.lane.JobDeadline > 0, "must be above 0"},
		{"cleanup-pause", c.lane.CleanupPause > 0, "must be above 0"},
		{"repeat-window", c.lane.RepeatWindow > 0, "must be above 0"},
		{"slow-read", c.lane.SlowRead > 0, "must be above 0"},
		{"poll", c.lane.Poll > 0, "must be above 0"},
		{"category", !draining || c.category == 1 || c.category == 2 || c.category == 4, "must be 1, 2 or 4"},
		{"through", !draining || c.through >= 0, "is required: a message ID, 0 or above"},
	}
	for _, check := range checks {
		if !check.ok {
			return fmt.Errorf("--%s %s", check.flag, check.want)
		}
	}
	return nil
}

func plan(ctx context.Context, r lane.Reader, c config, tel *telemetry.Telemetry, clock lane.Clock) error {
	l, err := newLane(ctx, r, nil, c, tel, clock)
	if err != nil {
		return err
	}
	report := l.Tick(ctx)
	tel.Connected(report)
	if report.ProbedAt.IsZero() {
		return errors.New("plan: ListQueues failed")
	}
	tel.Summarize(report)
	tel.Publish(report)
	return nil
}

// run serves /metrics first and asks DescribeCluster once a tick until it
// answers, so a lane started during a frontend outage waits instead of
// exiting. The admin client's interceptor counts each failure and logs each
// change of code.
func run(ctx context.Context, r lane.Reader, w lane.Writer, c config, tel *telemetry.Telemetry, clock lane.Clock) error {
	ln, err := net.Listen("tcp", c.metricsAddr)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", tel)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()
	var l *lane.Lane
	summarized := false
	loop(ctx, clock, c.lane.Tick, func(ctx context.Context) {
		if l == nil {
			started, err := newLane(ctx, r, w, c, tel, clock)
			if err != nil {
				return
			}
			l = started
		}
		report := l.Tick(ctx)
		tel.Connected(report)
		if !summarized && !report.ProbedAt.IsZero() {
			tel.Summarize(report)
			summarized = true
		}
		tel.Publish(report)
	})
	return nil
}

// drain prints the plan without a Writer, and drains with one.
func drain(ctx context.Context, r lane.Reader, w lane.Writer, c config, tel *telemetry.Telemetry, clock lane.Clock) error {
	o, err := options(ctx, r, c, tel, clock)
	if err != nil {
		return err
	}
	d := lane.DrainOptions{Options: o, Category: lane.Category(c.category), Through: c.through, Job: tel.DrainJob, Wait: tel.DrainWait}
	if w == nil {
		p, err := lane.PlanDrain(ctx, r, d)
		if err != nil {
			return err
		}
		tel.DrainPlan(p)
		return nil
	}
	report := lane.Drain(ctx, r, w, d)
	tel.DrainEnd(report)
	if report.Reason != lane.DrainThrough {
		return fmt.Errorf("drain stopped: %s", report.Reason)
	}
	return nil
}

func newLane(ctx context.Context, r lane.Reader, w lane.Writer, c config, tel *telemetry.Telemetry, clock lane.Clock) (*lane.Lane, error) {
	o, err := options(ctx, r, c, tel, clock)
	if err != nil {
		return nil, err
	}
	return lane.New(r, w, o), nil
}

// options reads DescribeCluster first: the cluster name decides which queues
// are in scope.
func options(ctx context.Context, r lane.Reader, c config, tel *telemetry.Telemetry, clock lane.Clock) (lane.Options, error) {
	cluster, err := r.DescribeCluster(ctx)
	if err != nil {
		return lane.Options{}, err
	}
	return lane.Options{
		Cluster:       cluster.Name,
		ServerVersion: cluster.ServerVersion,
		AllowUntested: c.allowUntested,
		Config:        c.lane,
		Clock:         clock,
		Progress:      tel.Progress,
	}, nil
}

func loop(ctx context.Context, clock lane.Clock, every time.Duration, tick func(context.Context)) {
	for ctx.Err() == nil {
		started := clock.Now()
		tick(ctx)
		clock.Sleep(ctx, started.Add(every).Sub(clock.Now()))
	}
}

type wall struct{}

func (wall) Now() time.Time { return time.Now() }

func (wall) Sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
