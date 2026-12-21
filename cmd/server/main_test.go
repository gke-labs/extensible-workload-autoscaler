package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/server/internal/store"
)

func TestStorezHandler(t *testing.T) {
	s := store.NewMemoryStore()
	polDefault := pb.Policy_builder{
		Id: pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("web")}.Build(),
	}.Build()
	polOther := pb.Policy_builder{
		Id: pb.PolicyId_builder{ClusterName: new("c2"), Namespace: new("staging"), Name: new("api")}.Build(),
	}.Build()
	if _, err := s.CreatePolicy("default", polDefault); err != nil {
		t.Fatalf("CreatePolicy(default) error = %v", err)
	}
	if _, err := s.CreatePolicy("c2", polOther); err != nil {
		t.Fatalf("CreatePolicy(c2) error = %v", err)
	}

	handler := newStorezHandler(s)

	t.Run("full_store_dump_without_query_params", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/storez", nil)
		handler(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /storez status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
		var got map[string]json.RawMessage
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("json.Unmarshal() error = %v", err)
		}
		if len(got) != 2 {
			t.Errorf("Dump policy count = %d, want 2", len(got))
		}
	})

	t.Run("single_policy_explicit_cluster", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/storez?cluster=c2&namespace=staging&name=api", nil)
		handler(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /storez status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
		var got struct {
			Policy struct {
				ID struct {
					ClusterName string `json:"cluster_name"`
					Namespace   string `json:"namespace"`
					Name        string `json:"name"`
				} `json:"id"`
			} `json:"Policy"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("json.Unmarshal() error = %v", err)
		}
		if got.Policy.ID.ClusterName != "c2" || got.Policy.ID.Namespace != "staging" || got.Policy.ID.Name != "api" {
			t.Errorf("Filtered policy ID = %+v, want c2/staging/api", got.Policy.ID)
		}
	})

	t.Run("single_policy_defaults_cluster_to_default", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/storez?namespace=prod&name=web", nil)
		handler(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /storez status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
		var got struct {
			Policy struct {
				ID struct {
					ClusterName string `json:"cluster_name"`
					Namespace   string `json:"namespace"`
					Name        string `json:"name"`
				} `json:"id"`
			} `json:"Policy"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("json.Unmarshal() error = %v", err)
		}
		if got.Policy.ID.ClusterName != "default" || got.Policy.ID.Namespace != "prod" || got.Policy.ID.Name != "web" {
			t.Errorf("Filtered policy ID = %+v, want default/prod/web", got.Policy.ID)
		}
	})

	t.Run("partial_filter_params_return_bad_request", func(t *testing.T) {
		for _, target := range []string{
			"/storez?namespace=prod",
			"/storez?name=web",
			"/storez?cluster=c2",
			"/storez?namespace=&name=",
			"/storez?cluster=",
		} {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, target, nil)
			handler(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("GET %s status = %d, want 400", target, rec.Code)
			}
		}
	})

	t.Run("unknown_policy_returns_not_found", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/storez?cluster=default&namespace=prod&name=missing", nil)
		handler(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Errorf("GET missing policy status = %d, want 404", rec.Code)
		}
	})
}
