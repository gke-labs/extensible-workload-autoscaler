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
	// newScraper creates the scrape function of a target, called once when its
	// goroutine starts so stateful exporters are isolated per target.
	newScraper func(t target) func(ctx context.Context)

	running map[target]*runningScraper
}

type runningScraper struct {
	cancel context.CancelFunc
	done   chan struct{} // Closed when the goroutine returns.
}

func newScraperSet(newScraper func(t target) func(ctx context.Context)) *scraperSet {
	return &scraperSet{
		newScraper: newScraper,
		running:    make(map[target]*runningScraper),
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

	s.stopScrapers(func(t target) bool { return desired[t] })

	for t := range desired {
		if _, ok := s.running[t]; ok {
			continue
		}
		slog.Info("Starting scraper", "exporter", t.exporter, "url", t.url, "interval", t.interval)
		s.start(ctx, t)
	}
}

// stop stops all the scrapers and waits for their goroutines to return.
func (s *scraperSet) stop() {
	s.stopScrapers(func(target) bool { return false })
}

// stopScrapers stops the scrapers of the targets that keep doesn't keep: it
// cancels all of them first, then waits for their goroutines to return.
// Internal to sync and stop.
func (s *scraperSet) stopScrapers(keep func(t target) bool) {
	var stopped []target
	for t, r := range s.running {
		if keep(t) {
			continue
		}
		slog.Info("Stopping scraper", "exporter", t.exporter, "url", t.url)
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
	scrape := s.newScraper(t)
	go func() {
		defer close(r.done)
		s.run(ctx, t.interval, scrape)
	}()
}

// run is the goroutine of a target: it scrapes the target's endpoint right
// away, then every interval, until the context is cancelled. Internal to start.
func (s *scraperSet) run(ctx context.Context, interval time.Duration, scrape func(ctx context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		scrape(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
