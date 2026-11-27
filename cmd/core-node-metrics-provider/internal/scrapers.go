package internal

import (
	"context"
	"log/slog"
	"time"
)

// scraperSet runs one goroutine per scrape target.
//
// A goroutine is started when its target appears and stopped when it
// disappears. A target is immutable: when it changes, it is a different
// target, so its goroutine is stopped and a new one is started.
//
// sync and stop must be called from a single goroutine.
type scraperSet struct {
	interval time.Duration
	// scrape scrapes the endpoint of a target once and sends what is exported
	// from it.
	scrape func(ctx context.Context, t target)

	running map[target]*runningScraper
}

type runningScraper struct {
	cancel context.CancelFunc
	done   chan struct{} // Closed when the goroutine returns.
}

func newScraperSet(interval time.Duration, scrape func(ctx context.Context, t target)) *scraperSet {
	return &scraperSet{
		interval: interval,
		scrape:   scrape,
		running:  make(map[target]*runningScraper),
	}
}

// sync makes the running scrapers match the targets: a goroutine is started
// for each new target, and stopped for each target no longer scraped. The
// goroutines of removed targets are stopped, and waited for, before the new
// ones are started.
func (s *scraperSet) sync(ctx context.Context, targets []target) {
	desired := make(map[target]bool, len(targets))
	for _, t := range targets {
		desired[t] = true
	}

	for t, r := range s.running {
		if desired[t] {
			continue
		}
		slog.Info("Stopping scraper", "exporter", t.exporter, "url", t.url)
		r.cancel()
		<-r.done
		delete(s.running, t)
	}

	for t := range desired {
		if _, ok := s.running[t]; ok {
			continue
		}
		slog.Info("Starting scraper", "exporter", t.exporter, "url", t.url)
		s.start(ctx, t)
	}
}

func (s *scraperSet) start(ctx context.Context, t target) {
	ctx, cancel := context.WithCancel(ctx)
	r := &runningScraper{cancel: cancel, done: make(chan struct{})}
	s.running[t] = r
	go func() {
		defer close(r.done)
		s.run(ctx, t)
	}()
}

// run scrapes the endpoint of a target right away, then every interval, until
// the context is cancelled.
func (s *scraperSet) run(ctx context.Context, t target) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		s.scrape(ctx, t)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// stop stops all the scrapers and waits for their goroutines to return.
func (s *scraperSet) stop() {
	for _, r := range s.running {
		r.cancel()
	}
	for t, r := range s.running {
		<-r.done
		delete(s.running, t)
	}
}
