package store

import (
	"encoding/json"
	"time"

	"geo-link-key-rotation-control/internal/apperr"
)

func encodeJSON(value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", apperr.Wrap(apperr.StorageFailure, "encode persisted JSON", err)
	}
	return string(data), nil
}

func decodeJSON(raw string, value any) error {
	if err := json.Unmarshal([]byte(raw), value); err != nil {
		return apperr.Wrap(apperr.StorageFailure, "decode persisted JSON", err)
	}
	return nil
}

func timeString(value time.Time) string { return value.UTC().Format(time.RFC3339Nano) }

func parseTime(value string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, apperr.Wrap(apperr.StorageFailure, "decode persisted timestamp", err)
	}
	return parsed, nil
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}
