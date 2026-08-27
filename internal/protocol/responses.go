package protocol

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"geo-link-key-rotation-control/internal/apperr"
)

type errorBody struct {
	Error struct {
		Code    apperr.Code `json:"code"`
		Message string      `json:"message"`
	} `json:"error"`
}

func statusFor(code apperr.Code) int {
	switch code {
	case apperr.InvalidRequest, apperr.StageOrder:
		return http.StatusBadRequest
	case apperr.InvalidSignature:
		return http.StatusUnauthorized
	case apperr.UnsupportedVersion:
		return http.StatusUnprocessableEntity
	case apperr.NotFound, apperr.ResultNotReady:
		return http.StatusNotFound
	case apperr.EpochRegression, apperr.EpochConflict, apperr.IdempotencyConflict,
		apperr.OptimisticConflict, apperr.IllegalTransition, apperr.ParticipationFrozen,
		apperr.ResultConflict, apperr.LeaseBusy:
		return http.StatusConflict
	case apperr.DeviceUnreachable:
		return http.StatusServiceUnavailable
	case apperr.DeviceRejected:
		return http.StatusBadGateway
	default:
		return http.StatusInternalServerError
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, err error) {
	code := apperr.CodeOf(err)
	body := errorBody{}
	body.Error.Code = code
	body.Error.Message = err.Error()
	writeJSON(w, statusFor(code), body)
}

func decodeBody(w http.ResponseWriter, r *http.Request, target any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return apperr.Wrap(apperr.InvalidRequest, "request body is not valid JSON", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return apperr.New(apperr.InvalidRequest, "request must contain one JSON document")
	}
	return nil
}

func requireMethod(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method == method {
		return true
	}
	w.Header().Set("Allow", method)
	writeError(w, apperr.New(apperr.InvalidRequest, "method not allowed"))
	return false
}
