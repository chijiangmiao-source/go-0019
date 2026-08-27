package protocol

import (
	"net/http"
	"strconv"
	"strings"

	"geo-link-key-rotation-control/internal/apperr"
	"geo-link-key-rotation-control/internal/model"
)

func (s *Server) rotations(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var input model.ProposalInput
	if err := decodeBody(w, r, &input); err != nil {
		writeError(w, err)
		return
	}
	proposal, replay, err := s.service.SubmitProposal(r.Context(), input)
	if err != nil {
		writeError(w, err)
		return
	}
	status := http.StatusCreated
	if replay {
		status = http.StatusOK
	}
	writeJSON(w, status, map[string]any{"proposal_id": proposal.ID,
		"target_epoch": proposal.TargetEpoch, "state": proposal.State,
		"state_version": proposal.StateVersion, "idempotent_replay": replay})
}

func (s *Server) rotationResource(w http.ResponseWriter, r *http.Request) {
	remainder := strings.TrimPrefix(r.URL.Path, "/v1/rotations/")
	parts := strings.Split(strings.Trim(remainder, "/"), "/")
	if len(parts) == 1 && parts[0] != "" {
		if !requireMethod(w, r, http.MethodGet) {
			return
		}
		view, err := s.service.Rotation(r.Context(), parts[0])
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, view)
		return
	}
	if len(parts) == 2 && parts[0] != "" && parts[1] == "dispatch" {
		if !requireMethod(w, r, http.MethodPost) {
			return
		}
		proposal, replay, err := s.service.StartDispatch(r.Context(), parts[0])
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{"proposal_id": proposal.ID,
			"state": proposal.State, "state_version": proposal.StateVersion,
			"idempotent_replay": replay})
		return
	}
	writeError(w, apperr.New(apperr.NotFound, "rotation endpoint not found"))
}

func (s *Server) deviceAcknowledgements(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var input model.AckInput
	if err := decodeBody(w, r, &input); err != nil {
		writeError(w, err)
		return
	}
	outcome, err := s.service.SubmitAcknowledgement(r.Context(), input)
	if err != nil {
		writeError(w, err)
		return
	}
	status := http.StatusCreated
	if outcome.NoticeCode == string(apperr.DuplicateNotCounted) {
		status = http.StatusOK
	} else if outcome.Late {
		status = http.StatusAccepted
	}
	writeJSON(w, status, outcome)
}

func (s *Server) epochResource(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	remainder := strings.TrimPrefix(r.URL.Path, "/v1/epochs/")
	parts := strings.Split(strings.Trim(remainder, "/"), "/")
	if len(parts) != 2 || parts[1] != "result" {
		writeError(w, apperr.New(apperr.NotFound, "epoch result endpoint not found"))
		return
	}
	epoch, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || epoch <= 0 {
		writeError(w, apperr.New(apperr.InvalidRequest, "epoch must be a positive integer"))
		return
	}
	result, err := s.service.Result(r.Context(), epoch)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) advanceClock(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var request struct {
		Slot int64 `json:"slot"`
	}
	if err := decodeBody(w, r, &request); err != nil {
		writeError(w, err)
		return
	}
	if request.Slot < 0 || !s.manual.Advance(request.Slot) {
		writeError(w, apperr.New(apperr.InvalidRequest, "logical clock cannot move backward"))
		return
	}
	if err := s.service.Advance(r.Context()); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"logical_slot": s.manual.Slot()})
}
