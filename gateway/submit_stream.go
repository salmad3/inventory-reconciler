package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
)

// The upstream caller retains every line until it records the matching
// receipt. No subsequent delivery starts after an uncertain send or write.
func submitStream(ctx context.Context, src io.ReadCloser, dst io.Writer, rt http.RoundTripper, base string) error {
	if _, err := destination(base); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer src.Close()
	defer cancel()
	items := make(chan inputRow)
	outstanding := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() { done <- readStream(ctx, src, items, outstanding) }()
	enc := json.NewEncoder(dst)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case item, ok := <-items:
			if !ok {
				return <-done
			}
			row := item.row
			ack, err := deliver(ctx, rt, base, row.ID, row.Body)
			if err != nil {
				return err
			}
			if err := enc.Encode(ack); err != nil {
				return err
			}
			<-outstanding
		}
	}
}
