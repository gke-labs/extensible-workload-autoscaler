package cron

import (
	"fmt"
	"strconv"
	"time"

	"github.com/robfig/cron/v3"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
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

func parseConfig(def *pb.RecommenderDefinition) (*config, error) {
	startStr := def.GetParams()["start"]
	endStr := def.GetParams()["end"]

	if startStr == "" {
		return nil, fmt.Errorf("missing start param")
	}
	if endStr == "" {
		return nil, fmt.Errorf("missing end param")
	}

	loc := time.Local
	if tz := def.GetParams()["timezone"]; tz != "" {
		l, err := time.LoadLocation(tz)
		if err != nil {
			return nil, fmt.Errorf("invalid timezone: %w", err)
		}
		loc = l
	}

	repStr := def.GetParams()["replicas"]
	if repStr == "" {
		return nil, fmt.Errorf("missing replicas param")
	}
	v, err := strconv.ParseInt(repStr, 10, 32)
	if err != nil {
		return nil, fmt.Errorf("invalid replicas format")
	}
	if v < 0 {
		return nil, fmt.Errorf("replicas must be >= 0")
	}

	var offScheduleReplicas int32
	if offRepStr := def.GetParams()["offScheduleReplicas"]; offRepStr != "" {
		offV, err := strconv.ParseInt(offRepStr, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid offScheduleReplicas format")
		}
		if offV < 0 {
			return nil, fmt.Errorf("offScheduleReplicas must be >= 0")
		}
		offScheduleReplicas = int32(offV)
	}

	return &config{
		start:               startStr,
		end:                 endStr,
		location:            loc,
		replicas:            int32(v),
		offScheduleReplicas: offScheduleReplicas,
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
