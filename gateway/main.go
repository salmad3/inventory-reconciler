// Command gateway delivers review batches to a private reconciliation service.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

func validWaits(grouped bool, admission, gather time.Duration) bool {
	if admission < 0 || gather < 0 {
		return false
	}
	if grouped {
		return admission <= 2*time.Second && gather <= 25*time.Millisecond
	}
	return admission <= 250*time.Millisecond && gather == 0
}

func serve(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	identity := fs.String("identity", "", "private server identity directory")
	state := fs.String("state", "", "private operator state directory")
	python := fs.String("python", "", "absolute path to the installed Python interpreter")
	var others []string
	fs.Func("separate-from", "require SQLite storage on a different filesystem from each specified absolute directory", func(value string) error {
		if value == "" {
			return errStoragePlacement
		}
		others = append(others, value)
		return nil
	})
	groups := fs.Bool("commit-groups", false, "commit waiting reviews together using one receiver worker")
	persist := fs.Bool("persist-journal", false, "retain the private SQLite rollback journal between group commits")
	adaptive := fs.Bool("adaptive-admission", false, "adjust worker concurrency in response to slow delivery commits")
	storage := fs.Duration("storage-wait", storageWait, "maximum wait for a recovering store (positive, up to 9s)")
	wait := fs.Duration("admission-wait", 0, "maximum wait for a worker slot (250ms or 2s with -commit-groups)")
	limit := fs.Int("commit-limit", maxWorkers, "maximum reviews dispatched per commit group (1 to 8)")
	gather := fs.Duration("commit-wait", 0, "maximum wait to fill a commit group (up to 25ms)")
	warm := fs.Int("warm-workers", 0, "initialize up to eight workers before accepting requests")
	listen := fs.String("listen", "127.0.0.1:8443", "private IP address and port")
	if err := fs.Parse(args); err != nil {
		return err
	}
	address, err := netip.ParseAddrPort(*listen)
	if err != nil || address.Port() == 0 || !(address.Addr().IsLoopback() || address.Addr().IsPrivate()) {
		return errors.New("listener must use a loopback or private IP address")
	}
	if fs.NArg() != 0 || !filepath.IsAbs(*state) || !private(*state, true) || !filepath.IsAbs(*python) {
		return errors.New("expected an absolute interpreter and private state directory")
	}
	if !validStorageWait(*storage) {
		return errors.New("invalid storage wait")
	}
	if !validWaits(*groups, *wait, *gather) {
		return errors.New("invalid admission or commit wait")
	}
	var explicitLimit bool
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "commit-limit" {
			explicitLimit = true
		}
	})
	if *limit < 1 || *limit > maxWorkers || (explicitLimit && !*groups) {
		return errors.New("-commit-limit requires -commit-groups and a value from 1 to 8")
	}
	if *persist && !*groups {
		return errors.New("-persist-journal requires -commit-groups")
	}
	if *groups && *warm > 1 {
		return errors.New("group commits use at most one warm worker")
	}
	g := &gateway{
		keys:          new(identities),
		backend:       worker{python: *python, state: *state, groups: *groups, persistJournal: *persist},
		admissionWait: *wait,
		storageWait:   *storage,
	}
	if len(others) != 0 {
		g.backend.volumes, err = guardStorage(*state, others...)
		if err != nil {
			return err
		}
	}
	g.pool.groupWait = *gather
	g.pool.groupLimit = *limit
	g.slots.adaptive = *adaptive
	if err := g.keys.reload(*identity); err != nil {
		return err
	}
	defer g.pool.close()
	if cause := g.backend.readiness(ctx); cause != "" {
		return fmt.Errorf("receiver preflight failed: %s", cause)
	}
	if !g.pool.warm(ctx, g.backend, *warm) {
		return errors.New("receiver warmup failed")
	}
	listener, err := net.Listen("tcp", address.String())
	if err != nil {
		return errors.New("unable to bind private listener")
	}
	reload := make(chan os.Signal, 1)
	signal.Notify(reload, syscall.SIGHUP)
	defer signal.Stop(reload)
	srv := g.server()
	done := make(chan error, 1)
	go func() {
		done <- srv.ServeTLS(&boundedListener{listener, make(chan struct{}, 64)}, "", "")
	}()
	slog.Info("private receiver started")
	for {
		select {
		case <-reload:
			if err := g.keys.reload(*identity); err != nil {
				slog.Error("identity reload rejected")
			} else {
				slog.Info("identity reloaded")
			}
		case <-ctx.Done():
			wait, cancel := context.WithTimeout(context.Background(), 22*time.Second)
			defer cancel()
			if err := srv.Shutdown(wait); err != nil {
				srv.Close()
				return errors.New("shutdown timed out")
			}
			return nil
		case <-done:
			return errors.New("private listener stopped unexpectedly")
		}
	}
}

func submit(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("submit", flag.ContinueOnError)
	identity := fs.String("identity", "", "private client identity directory")
	base := fs.String("to", "", "HTTPS origin")
	addresses := fs.String("routes", "", "ordered private gateway addresses for this origin")
	id := fs.String("id", "", "stable lowercase UUID for this batch")
	file := fs.String("batch", "", "owner-only JSON evidence file")
	stream := fs.Bool("stream", false, "submit one retained input line at a time and print its receipt")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected arguments")
	}
	if *stream && (*file != "" || *id != "") {
		return errors.New("cannot combine -stream with -batch or -id")
	}
	c, err := loadIdentity(*identity, false)
	if err != nil {
		return err
	}
	tr, err := deliveryRoutes(c, *addresses)
	if err != nil {
		return err
	}
	defer tr.CloseIdleConnections()
	if *stream {
		return submitStream(ctx, os.Stdin, os.Stdout, tr, *base)
	}
	data, err := readPrivate(*file, maxBody)
	if err != nil {
		return errors.New("cannot read private evidence file")
	}
	ack, err := deliver(ctx, tr, *base, *id, data)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(ack)
}

func run(ctx context.Context, args []string) error {
	if len(args) > 0 {
		switch args[0] {
		case "serve":
			return serve(ctx, args[1:])
		case "submit":
			return submit(ctx, args[1:])
		case "outbox":
			return runOutbox(ctx, args[1:])
		}
	}
	return errors.New("usage: gateway serve|submit|outbox [flags]")
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		if errors.Is(err, errFull) {
			os.Exit(75)
		}
		os.Exit(1)
	}
}
