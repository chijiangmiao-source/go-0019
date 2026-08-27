package protocol

import (
	"log/slog"
	"net/http"
	"time"

	"geo-link-key-rotation-control/internal/coordinator"
	"geo-link-key-rotation-control/internal/rotation"
)

// Server exposes the rotation protocol while keeping domain errors stable.
type Server struct {
	service *coordinator.Service
	clock   rotation.Clock
	manual  *rotation.ManualClock
	logger  *slog.Logger
	mux     *http.ServeMux
	started time.Time
}

func NewServer(service *coordinator.Service, clock rotation.Clock, enableClockAdmin bool, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	server := &Server{service: service, clock: clock, logger: logger,
		mux: http.NewServeMux(), started: time.Now().UTC()}
	if enableClockAdmin {
		server.manual, _ = clock.(*rotation.ManualClock)
	}
	server.routes()
	return server
}

func (s *Server) routes() {
	s.mux.HandleFunc("/healthz", s.health)
	s.mux.HandleFunc("/v1/rotations", s.rotations)
	s.mux.HandleFunc("/v1/rotations/", s.rotationResource)
	s.mux.HandleFunc("/v1/device-acks", s.deviceAcknowledgements)
	s.mux.HandleFunc("/v1/epochs/", s.epochResource)
	if s.manual != nil {
		s.mux.HandleFunc("/v1/admin/clock/advance", s.advanceClock)
	}
}

func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestStarted := time.Now()
		s.mux.ServeHTTP(w, r)
		s.logger.Debug("http request", "method", r.Method, "path", r.URL.Path,
			"duration", time.Since(requestStarted))
	})
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	if err := s.service.Health(r.Context()); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "ok", "logical_slot": s.clock.Slot(),
		"started_at": s.started,
	})
}
