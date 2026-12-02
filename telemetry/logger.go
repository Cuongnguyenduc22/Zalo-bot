package telemetry

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type LogLevel string

const (
	LevelInfo  LogLevel = "INFO"
	LevelWarn  LogLevel = "WARN"
	LevelError LogLevel = "ERROR"
)

type SystemLogger struct {
	LogFile string
	mu      sync.Mutex
	file    *os.File
	Silent  bool
}

var (
	sysLogger     *SystemLogger
	sysLoggerOnce sync.Once
)

func GetSystemLogger() *SystemLogger {
	sysLoggerOnce.Do(func() {
		sysLogger = &SystemLogger{
			LogFile: "logs/board_iv.log",
		}
		sysLogger.initialize()
	})
	return sysLogger
}

func (l *SystemLogger) initialize() {
	l.mu.Lock()
	defer l.mu.Unlock()

	dir := filepath.Dir(l.LogFile)
	_ = os.MkdirAll(dir, 0755)

	file, err := os.OpenFile(l.LogFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err == nil {
		l.file = file
	}
}

func (l *SystemLogger) InitializeSubLogger(name string) {
	// No-op for compatibility
}

func (l *SystemLogger) log(level LogLevel, component, message string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	entry := fmt.Sprintf("[%s] [%s] [%s] %s\n", now.Format("2006-01-02 15:04:05.000"), level, component, message)

	if l.file != nil {
		_, _ = l.file.WriteString(entry)
	}

	if !l.Silent {
		fmt.Print(entry)
	}
}

func (l *SystemLogger) Info(component, message string) {
	l.log(LevelInfo, component, message)
}

func (l *SystemLogger) Warn(component, message string) {
	l.log(LevelWarn, component, message)
}

func (l *SystemLogger) Error(component, message string) {
	l.log(LevelError, component, message)
}
