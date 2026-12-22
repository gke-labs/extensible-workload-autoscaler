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
// Users of a scraperSet create it with newScraperSet, then call only sync and
// stop, from a single goroutine. The other methods are internal.
type scraperSet struct {
	// scrape scrapes the endpoint of a target once and sends what is exported
	// from it.
	scrape func(ctx context.Context, t target)

	running map[target]*runningScraper
}

type runningScraper struct {
	cancel context.CancelFunc
	done   chan struct{} // Closed when the goroutine returns.
}

func newScraperSet(scrape func(ctx context.Context, t target)) *scraperSet {
	return &scraperSet{
		scrape:  scrape,
		running: make(map[target]*runningScraper),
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

	s.stopScrapers(ctx, func(t target) bool { return desired[t] })

	for t := range desired {
		if _, ok := s.running[t]; ok {
			continue
		}
		slog.DebugContext(ctx, "Starting scraper", "exporter", t.exporter, "url", t.url, "interval", t.interval)
		s.start(ctx, t)
	}
}

// stop stops all the scrapers and waits for their goroutines to return.
func (s *scraperSet) stop(ctx context.Context) {
	s.stopScrapers(ctx, func(target) bool { return false })
}

// stopScrapers stops the scrapers of the targets that keep doesn't keep: it
// cancels all of them first, then waits for their goroutines to return.
// Internal to sync and stop.
func (s *scraperSet) stopScrapers(ctx context.Context, keep func(t target) bool) {
	var stopped []target
	for t, r := range s.running {
		if keep(t) {
			continue
		}
		slog.DebugContext(ctx, "Stopping scraper", "exporter", t.exporter, "url", t.url)
		r.cancel()
		stopped = append(stopped, t)
	}
	for _, t := range stopped {
		<-s.running[t].done
		delete(s.running, t)
	}
}

// start starts the goroutine of a target. Internal to sync.
func (s *scraperSet) start(ctx context.Context, t target) {
	ctx, cancel := context.WithCancel(ctx)
	r := &runningScraper{cancel: cancel, done: make(chan struct{})}
	s.running[t] = r
	go func() {
		defer close(r.done)
		s.run(ctx, t)
	}()
}

// run is the goroutine of a target: it scrapes the target's endpoint right
// away, then every interval of the target, until the context is cancelled.
// Internal to start.
func (s *scraperSet) run(ctx context.Context, t target) {
	ticker := time.NewTicker(t.interval)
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
