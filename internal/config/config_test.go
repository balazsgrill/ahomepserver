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

func TestGetNonNegativeIntEnvForMaxToolOutput(t *testing.T) {
	const fallback = 16000

	t.Setenv("AHP_MAX_TOOL_OUTPUT_CHARS", "")
	if got := getNonNegativeIntEnv("AHP_MAX_TOOL_OUTPUT_CHARS", fallback); got != fallback {
		t.Fatalf("expected fallback %d when unset, got %d", fallback, got)
	}

	t.Setenv("AHP_MAX_TOOL_OUTPUT_CHARS", "8000")
	if got := getNonNegativeIntEnv("AHP_MAX_TOOL_OUTPUT_CHARS", fallback); got != 8000 {
		t.Fatalf("expected 8000, got %d", got)
	}

	t.Setenv("AHP_MAX_TOOL_OUTPUT_CHARS", "0")
	if got := getNonNegativeIntEnv("AHP_MAX_TOOL_OUTPUT_CHARS", fallback); got != 0 {
		t.Fatalf("expected 0 when explicitly set to 0, got %d", got)
	}

	t.Setenv("AHP_MAX_TOOL_OUTPUT_CHARS", "-10")
	if got := getNonNegativeIntEnv("AHP_MAX_TOOL_OUTPUT_CHARS", fallback); got != fallback {
		t.Fatalf("expected fallback %d for negative value, got %d", fallback, got)
	}

	t.Setenv("AHP_MAX_TOOL_OUTPUT_CHARS", "abc")
	if got := getNonNegativeIntEnv("AHP_MAX_TOOL_OUTPUT_CHARS", fallback); got != fallback {
		t.Fatalf("expected fallback %d for non-numeric value, got %d", fallback, got)
	}
}

