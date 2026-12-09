package config

import (
	"testing"
	"time"
)

func TestGetDurationEnvForLLMTimeout(t *testing.T) {
	const fallback = 90 * time.Second

	// Unset falls back to 90s
	t.Setenv("AHP_LLM_TIMEOUT", "")
	if got := getDurationEnv("AHP_LLM_TIMEOUT", fallback); got != fallback {
		t.Fatalf("expected fallback %v when unset, got %v", fallback, got)
	}

	// Valid duration string (e.g. 3600s) is parsed
	t.Setenv("AHP_LLM_TIMEOUT", "3600s")
	if got := getDurationEnv("AHP_LLM_TIMEOUT", fallback); got != time.Hour {
		t.Fatalf("expected 1h for AHP_LLM_TIMEOUT=3600s, got %v", got)
	}

	// Invalid duration string falls back to 90s
	t.Setenv("AHP_LLM_TIMEOUT", "not-a-duration")
	if got := getDurationEnv("AHP_LLM_TIMEOUT", fallback); got != fallback {
		t.Fatalf("expected fallback %v for invalid duration, got %v", fallback, got)
	}
}

