package logging

import (
	"bytes"
	"log"
	"strings"
	"sync"
	"testing"
)

// captureLog points the standard logger at a buffer for one test and
// restores the level in effect afterwards.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	captured := &bytes.Buffer{}
	previousOutput, previousFlags, previousLevel := log.Writer(), log.Flags(), currentLevel.Load()
	log.SetOutput(captured)
	t.Cleanup(func() {
		log.SetOutput(previousOutput)
		log.SetFlags(previousFlags)
		currentLevel.Store(previousLevel)
	})
	return captured
}

func TestInitAppliesKnownLevels(t *testing.T) {
	for configured, wantLevel := range map[string]Level{
		"debug": LevelDebug, "info": LevelInfo, "warn": LevelWarn, "error": LevelError, "WARN": LevelWarn,
	} {
		captured := captureLog(t)
		t.Setenv("NODE_LOG_LEVEL", configured)
		Init()
		if got := Level(currentLevel.Load()); got != wantLevel {
			t.Errorf("NODE_LOG_LEVEL=%s: level %v, want %v", configured, got, wantLevel)
		}
		if captured.Len() != 0 {
			t.Errorf("NODE_LOG_LEVEL=%s logged %q, want nothing", configured, captured.String())
		}
	}
}

// TestInitReportsUnknownLevel covers #177: a NODE_LOG_LEVEL that is not a
// level was ignored without a word, so a typo such as "warning" left a node
// logging at info with nothing to say why.
func TestInitReportsUnknownLevel(t *testing.T) {
	for _, levelInEffect := range []Level{LevelInfo, LevelError} {
		captured := captureLog(t)
		currentLevel.Store(int32(levelInEffect))
		t.Setenv("NODE_LOG_LEVEL", "warning")
		Init()

		if got := Level(currentLevel.Load()); got != levelInEffect {
			t.Errorf("an unknown level changed the level in effect from %v to %v", levelInEffect, got)
		}
		report := captured.String()
		wantLevelName := strings.ToLower(levelNames[levelInEffect])
		if strings.Count(report, "\n") != 1 || !strings.Contains(report, "[WARN]") ||
			!strings.Contains(report, `NODE_LOG_LEVEL="warning"`) || !strings.Contains(report, "logging at "+wantLevelName) {
			t.Errorf("with %s in effect, unknown level reported as %q; want one WARN line naming the value and %q",
				wantLevelName, report, "logging at "+wantLevelName)
		}
	}
}

func TestInitKeepsLevelWhenUnset(t *testing.T) {
	captured := captureLog(t)
	currentLevel.Store(int32(LevelWarn))
	t.Setenv("NODE_LOG_LEVEL", "")
	Init()
	if got := Level(currentLevel.Load()); got != LevelWarn || captured.Len() != 0 {
		t.Errorf("unset NODE_LOG_LEVEL: level %v, logged %q; want warn and nothing", got, captured.String())
	}
}

// TestLevelIsSafeToSetWhileLogging fails under the race detector if the
// level is a plain variable (#177).
func TestLevelIsSafeToSetWhileLogging(t *testing.T) {
	captureLog(t)
	t.Setenv("NODE_LOG_LEVEL", "error")
	var loggers sync.WaitGroup
	for logger := 0; logger < 4; logger++ {
		loggers.Add(1)
		go func() {
			defer loggers.Done()
			for line := 0; line < 200; line++ {
				Debug("line %d", line)
			}
		}()
	}
	for round := 0; round < 200; round++ {
		Init()
	}
	loggers.Wait()
}
