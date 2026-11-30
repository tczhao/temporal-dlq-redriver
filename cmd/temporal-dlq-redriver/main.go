package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/admin"
	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"github.com/tczhao/temporal-dlq-redriver/internal/telemetry"
)

// version is set at release with -ldflags "-X main.version=vX.Y.Z".
var version = "dev"

type config struct {
	admin         admin.Options
	mode          string
	lane          lane.Config
	batchSize     int
	metricsAddr   string
	allowUntested bool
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
	return nil
}

// parse registers every flag for both commands, so plan can run with the
// lane's own arguments; plan never writes whatever --mode says.
func parse(command string, args []string, stderr io.Writer) (config, error) {
	return config{}, nil
}

func plan(ctx context.Context, r lane.Reader, c config, tel *telemetry.Telemetry, clock lane.Clock) error {
	return nil
}

func run(ctx context.Context, r lane.Reader, w lane.Writer, c config, tel *telemetry.Telemetry, clock lane.Clock) error {
	return nil
}

func loop(ctx context.Context, clock lane.Clock, every time.Duration, tick func(context.Context)) {}
