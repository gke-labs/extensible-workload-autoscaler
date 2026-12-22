package scraper

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/exporter/exportertest"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/fetcher"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/fetcher/fetchertest"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-cluster-metrics-provider/internal/model"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/logtest"
)

func TestNewValidation(t *testing.T) {
	f := fetchertest.NewFakeFetcher(fetcher.Type("test"), nil)
	e := exportertest.NewFakeExporter(nil)

	tests := []struct {
		name string
		opts *Options
		f    Fetcher
		e    Exporter
	}{
		{name: "nil_options", opts: nil, f: f, e: e},
		{name: "zero_period", opts: &Options{Period: 0, Timeout: time.Second}, f: f, e: e},
		{name: "negative_period", opts: &Options{Period: -time.Second, Timeout: time.Second}, f: f, e: e},
		{name: "zero_timeout", opts: &Options{Period: time.Second, Timeout: 0}, f: f, e: e},
		{name: "negative_timeout", opts: &Options{Period: time.Second, Timeout: -time.Second}, f: f, e: e},
		{name: "timeout_exceeds_period", opts: &Options{Period: time.Second, Timeout: 2 * time.Second}, f: f, e: e},
		{name: "nil_fetcher", opts: &Options{Period: time.Second, Timeout: time.Second}, f: nil, e: e},
		{name: "nil_exporter", opts: &Options{Period: time.Second, Timeout: time.Second}, f: f, e: nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.opts, tc.f, tc.e); err == nil {
				t.Fatal("New() expected error, got nil")
			}
		})
	}
}

func TestScraperRun(t *testing.T) {
	t.Run("scrapes_immediately_and_periodically_until_cancelled", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const fetcherType = fetcher.Type("synctest_periodic")
			points := model.MetricPoints{{Timestamp: time.Now(), Value: 7}}
			f := fetchertest.NewFakeFetcher(fetcherType, func(ctx context.Context) (model.MetricPoints, error) {
				return points, nil
			})
			e := exportertest.NewFakeExporter(func(ctx context.Context, got model.MetricPoints) error {
				if len(got) != 1 || got[0].Value != 7 {
					t.Errorf("Unexpected exported points: %+v", got)
				}
				return nil
			})

			s, err := New(&Options{Period: 10 * time.Second, Timeout: 5 * time.Second}, f, e)
			if err != nil {
				t.Fatalf("New() unexpected error: %v", err)
			}

			var beforeSuccess, beforeSamples, beforeIntervals dto.Metric
			if err := scrapesTotal.WithLabelValues(statusSuccess, string(fetcherType)).Write(&beforeSuccess); err != nil {
				t.Fatalf("Writing success counter: %v", err)
			}
			if err := parsedSamplesTotal.WithLabelValues(string(fetcherType)).Write(&beforeSamples); err != nil {
				t.Fatalf("Writing samples counter: %v", err)
			}
			if err := interScrapeIntervalSeconds.WithLabelValues(string(fetcherType)).(interface{ Write(*dto.Metric) error }).Write(&beforeIntervals); err != nil {
				t.Fatalf("Writing interval histogram: %v", err)
			}

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() {
				s.Run(ctx)
				close(done)
			}()

			synctest.Wait()
			if got := f.Calls(); got != 1 {
				t.Fatalf("Initial FetchMetric calls = %d, want 1", got)
			}

			time.Sleep(10 * time.Second)
			synctest.Wait()
			if got := f.Calls(); got != 2 {
				t.Fatalf("FetchMetric calls after 1 period = %d, want 2", got)
			}

			cancel()
			synctest.Wait()
			<-done

			if got := len(e.Received()); got != 2 {
				t.Errorf("len(exporter.Received()) = %d, want 2", got)
			}

			var afterSuccess, afterSamples, afterIntervals dto.Metric
			if err := scrapesTotal.WithLabelValues(statusSuccess, string(fetcherType)).Write(&afterSuccess); err != nil {
				t.Fatalf("Writing success counter: %v", err)
			}
			if err := parsedSamplesTotal.WithLabelValues(string(fetcherType)).Write(&afterSamples); err != nil {
				t.Fatalf("Writing samples counter: %v", err)
			}
			if err := interScrapeIntervalSeconds.WithLabelValues(string(fetcherType)).(interface{ Write(*dto.Metric) error }).Write(&afterIntervals); err != nil {
				t.Fatalf("Writing interval histogram: %v", err)
			}
			if diff := afterSuccess.GetCounter().GetValue() - beforeSuccess.GetCounter().GetValue(); diff != 2 {
				t.Errorf("ScrapesTotal success delta = %v, want 2", diff)
			}
			if diff := afterSamples.GetCounter().GetValue() - beforeSamples.GetCounter().GetValue(); diff != 2 {
				t.Errorf("ParsedSamplesTotal delta = %v, want 2", diff)
			}
			if diff := afterIntervals.GetHistogram().GetSampleCount() - beforeIntervals.GetHistogram().GetSampleCount(); diff != 1 {
				t.Errorf("InterScrapeIntervalSeconds sample count delta = %v, want 1", diff)
			}
		})
	})

	t.Run("does_not_scrape_when_already_cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		f := fetchertest.NewFakeFetcher(fetcher.Type("pre_cancelled"), nil)
		e := exportertest.NewFakeExporter(nil)
		s, err := New(&Options{Period: time.Second, Timeout: time.Second}, f, e)
		if err != nil {
			t.Fatalf("New() unexpected error: %v", err)
		}

		s.Run(ctx)
		if got := f.Calls(); got != 0 {
			t.Errorf("FetchMetric calls = %d, want 0 for pre-cancelled context", got)
		}
	})

	t.Run("skips_export_when_fetch_fails", func(t *testing.T) {
		f := fetchertest.NewFakeFetcher(fetcher.Type("test"), func(ctx context.Context) (model.MetricPoints, error) {
			return nil, errors.New("backend down")
		})
		e := exportertest.NewFakeExporter(nil)

		s, err := New(&Options{Period: time.Hour, Timeout: time.Second}, f, e)
		if err != nil {
			t.Fatalf("New() unexpected error: %v", err)
		}

		s.scrape(t.Context())
		if len(e.Received()) != 0 {
			t.Errorf("len(exporter.Received()) = %d, want 0", len(e.Received()))
		}
	})

	t.Run("counts_error_metric_when_export_fails", func(t *testing.T) {
		const fetcherType = fetcher.Type("export_err_test")
		f := fetchertest.NewFakeFetcher(fetcherType, func(ctx context.Context) (model.MetricPoints, error) {
			return model.MetricPoints{{Value: 1}}, nil
		})
		e := exportertest.NewFakeExporter(func(ctx context.Context, points model.MetricPoints) error {
			return errors.New("ingest failed")
		})

		s, err := New(&Options{Period: time.Hour, Timeout: time.Second}, f, e)
		if err != nil {
			t.Fatalf("New() unexpected error: %v", err)
		}

		var before dto.Metric
		if err := scrapesTotal.WithLabelValues(statusError, string(fetcherType)).Write(&before); err != nil {
			t.Fatalf("Writing counter: %v", err)
		}
		s.scrape(t.Context())
		var after dto.Metric
		if err := scrapesTotal.WithLabelValues(statusError, string(fetcherType)).Write(&after); err != nil {
			t.Fatalf("Writing counter: %v", err)
		}
		if diff := after.GetCounter().GetValue() - before.GetCounter().GetValue(); diff != 1 {
			t.Errorf("ScrapesTotal error delta = %v, want 1", diff)
		}
	})

	t.Run("enforces_fetch_timeout_via_context", func(t *testing.T) {
		var sawDeadline bool
		f := fetchertest.NewFakeFetcher(fetcher.Type("test"), func(ctx context.Context) (model.MetricPoints, error) {
			_, sawDeadline = ctx.Deadline()
			return nil, nil
		})
		e := exportertest.NewFakeExporter(nil)

		s, err := New(&Options{Period: time.Hour, Timeout: 500 * time.Millisecond}, f, e)
		if err != nil {
			t.Fatalf("New() unexpected error: %v", err)
		}
		s.scrape(t.Context())
		if !sawDeadline {
			t.Error("Expected fetch context to carry a deadline")
		}
	})

	t.Run("does_not_count_error_metric_when_parent_context_is_cancelled_during_fetch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		f := fetchertest.NewFakeFetcher(fetcher.Type("cancel_fetch_test"), func(ctx context.Context) (model.MetricPoints, error) {
			return nil, ctx.Err()
		})
		e := exportertest.NewFakeExporter(nil)

		s, err := New(&Options{Period: time.Hour, Timeout: time.Second}, f, e)
		if err != nil {
			t.Fatalf("New() unexpected error: %v", err)
		}

		var before dto.Metric
		if err := scrapesTotal.WithLabelValues(statusError, "cancel_fetch_test").Write(&before); err != nil {
			t.Fatalf("Writing counter: %v", err)
		}
		s.scrape(ctx)
		var after dto.Metric
		if err := scrapesTotal.WithLabelValues(statusError, "cancel_fetch_test").Write(&after); err != nil {
			t.Fatalf("Writing counter: %v", err)
		}
		if after.GetCounter().GetValue() != before.GetCounter().GetValue() {
			t.Errorf("ScrapesTotal error count incremented on clean cancel: %v -> %v",
				before.GetCounter().GetValue(), after.GetCounter().GetValue())
		}
	})

	t.Run("does_not_count_error_metric_when_parent_context_is_cancelled_during_export", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())

		f := fetchertest.NewFakeFetcher(fetcher.Type("cancel_export_test"), func(ctx context.Context) (model.MetricPoints, error) {
			cancel()
			return model.MetricPoints{{Value: 1}}, nil
		})
		e := exportertest.NewFakeExporter(func(ctx context.Context, points model.MetricPoints) error {
			return ctx.Err()
		})

		s, err := New(&Options{Period: time.Hour, Timeout: time.Second}, f, e)
		if err != nil {
			t.Fatalf("New() unexpected error: %v", err)
		}

		var before dto.Metric
		if err := scrapesTotal.WithLabelValues(statusError, "cancel_export_test").Write(&before); err != nil {
			t.Fatalf("Writing counter: %v", err)
		}
		s.scrape(ctx)
		var after dto.Metric
		if err := scrapesTotal.WithLabelValues(statusError, "cancel_export_test").Write(&after); err != nil {
			t.Fatalf("Writing counter: %v", err)
		}
		if after.GetCounter().GetValue() != before.GetCounter().GetValue() {
			t.Errorf("ScrapesTotal error count incremented on export cancel: %v -> %v",
				before.GetCounter().GetValue(), after.GetCounter().GetValue())
		}
	})

	t.Run("throttles_fetch_errors_per_metric_with_context_attrs", func(t *testing.T) {
		logs, restoreLogs := logtest.InitRecording()
		t.Cleanup(restoreLogs)

		f := fetchertest.NewFakeFetcher(fetcher.Type("log_throttle_test"), func(ctx context.Context) (model.MetricPoints, error) {
			return nil, errors.New("backend down")
		})
		e := exportertest.NewFakeExporter(nil)

		s, err := New(&Options{Period: time.Hour, Timeout: time.Second}, f, e)
		if err != nil {
			t.Fatalf("New() unexpected error: %v", err)
		}

		ctxQPS := log.CtxWithAttrs(t.Context(),
			log.ClusterAttr("prod"),
			log.PolicyAttr(log.KRef("app", "web")),
			log.MetricAttr("qps"),
			log.OwnerAttr("linear"),
		)
		ctxLat := log.CtxWithAttrs(t.Context(),
			log.ClusterAttr("prod"),
			log.PolicyAttr(log.KRef("app", "web")),
			log.MetricAttr("latency"),
		)

		s.scrape(ctxQPS)
		s.scrape(ctxQPS) // Throttled
		s.scrape(ctxLat) // Different metric: logged

		lines := logs.Lines()
		if len(lines) != 2 {
			t.Fatalf("Logged %d lines, want 2:\n%s", len(lines), strings.Join(lines, "\n"))
		}
		for _, want := range []string{`"severity":"ERROR"`, `"cluster":"prod"`, `"name":"web"`, `"namespace":"app"`, `"metric":"qps"`, `"metricOwner":"linear"`, "backend down"} {
			if !strings.Contains(lines[0], want) {
				t.Errorf("First log line = %q, want substring %q", lines[0], want)
			}
		}
		if !strings.Contains(lines[1], `"metric":"latency"`) || strings.Contains(lines[1], `"metricOwner"`) {
			t.Errorf("Second log line = %q, want metric latency without metricOwner", lines[1])
		}
	})
}
