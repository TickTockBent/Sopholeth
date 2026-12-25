package logging

import (
	"fmt"
	"log"
	"os"
	"strings"
	"sync/atomic"
)

type Level int

const (
	LevelDebug Level = iota
	LevelInfo
	LevelWarn
	LevelError
)

var levelNames = map[Level]string{
	LevelDebug: "DEBUG",
	LevelInfo:  "INFO",
	LevelWarn:  "WARN",
	LevelError: "ERROR",
}

// configuredNames maps a NODE_LOG_LEVEL value to its level.
var configuredNames = map[string]Level{
	"debug": LevelDebug,
	"info":  LevelInfo,
	"warn":  LevelWarn,
	"error": LevelError,
}

// currentLevel holds the Level in effect. It is atomic because Init may run
// while other goroutines are already logging.
var currentLevel atomic.Int32

func init() {
	currentLevel.Store(int32(LevelInfo))
}

// Init applies NODE_LOG_LEVEL. An empty value keeps the level in effect. A
// value that is not a level keeps it too, and is reported once, at any
// level, with the level that stays in effect.
func Init() {
	log.SetFlags(log.Ldate | log.Ltime)
	configured := os.Getenv("NODE_LOG_LEVEL")
	if configured == "" {
		return
	}
	level, known := configuredNames[strings.ToLower(configured)]
	if !known {
		log.Printf("[%s] NODE_LOG_LEVEL=%q is not a log level (debug, info, warn or error); logging at %s",
			levelNames[LevelWarn], configured, strings.ToLower(levelNames[Level(currentLevel.Load())]))
		return
	}
	currentLevel.Store(int32(level))
}

func logf(level Level, format string, args ...any) {
	if level < Level(currentLevel.Load()) {
		return
	}
	msg := fmt.Sprintf(format, args...)
	log.Printf("[%s] %s", levelNames[level], msg)
}

func Debug(format string, args ...any) { logf(LevelDebug, format, args...) }
func Info(format string, args ...any)  { logf(LevelInfo, format, args...) }
func Warn(format string, args ...any)  { logf(LevelWarn, format, args...) }
func Error(format string, args ...any) { logf(LevelError, format, args...) }
