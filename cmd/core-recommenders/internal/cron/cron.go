package cron

import (
	"fmt"
	"time"

	"github.com/robfig/cron/v3"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/recommender/params"
)

type Recommender struct {
	Clock clock.Clock
}

type config struct {
	start               string
	end                 string
	location            *time.Location
	replicas            int32
	offScheduleReplicas int32
}

func (r *Recommender) Recommend(*pb.RecommenderDefinition, *pb.ControlMetrics, *pb.ControlMetrics, int32, *pb.Workload, *pb.WorkloadRef) *pb.Recommendation {
	return nil
}

func (r *Recommender) PeriodicRecommend(def *pb.RecommenderDefinition) *pb.Recommendation {
	cfg, err := parseConfig(def)
	if err != nil {
		return pb.Recommendation_builder{
			Message: new(err.Error()),
		}.Build()
	}

	inWindow, err := checkCron(cfg.start, cfg.end, cfg.location, r.now())
	if err != nil {
		return pb.Recommendation_builder{
			Message: new(err.Error()),
		}.Build()
	}

	desired := cfg.offScheduleReplicas
	if inWindow {
		desired = cfg.replicas
	}

	return pb.Recommendation_builder{
		Replicas: new(desired),
	}.Build()
}

func (r *Recommender) now() time.Time {
	if r.Clock != nil {
		return r.Clock.Now()
	}
	return time.Now()
}

type rawConfig struct {
	Start               string `param:"start"`
	End                 string `param:"end"`
	Timezone            string `param:"timezone,default=UTC"`
	Replicas            int32  `param:"replicas,min=0"`
	OffScheduleReplicas int32  `param:"offScheduleReplicas,default=0,min=0"`
}

func parseConfig(def *pb.RecommenderDefinition) (*config, error) {
	var raw rawConfig
	if err := params.Parse(&raw, def.GetParams()); err != nil {
		return nil, err
	}

	loc, err := time.LoadLocation(raw.Timezone)
	if err != nil {
		return nil, fmt.Errorf("invalid timezone: %w", err)
	}

	return &config{
		start:               raw.Start,
		end:                 raw.End,
		location:            loc,
		replicas:            raw.Replicas,
		offScheduleReplicas: raw.OffScheduleReplicas,
	}, nil
}

func checkCron(start, end string, loc *time.Location, now time.Time) (bool, error) {
	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
	s, err := parser.Parse(start)
	if err != nil {
		return false, err
	}
	e, err := parser.Parse(end)
	if err != nil {
		return false, err
	}

	nowInLoc := now.In(loc)
	nextStart := s.Next(nowInLoc)
	nextEnd := e.Next(nowInLoc)

	return nextStart.After(nextEnd), nil
}
