//go:build linux
// +build linux

package net

import (
	"fmt"
	"log"
	"os"
	"time"
)

// SimpleLogger is a basic implementation of the Logger interface
type SimpleLogger struct {
	logger *log.Logger
	level  LogLevel
}

type LogLevel int

const (
	DebugLevel LogLevel = iota
	InfoLevel
	ErrorLevel
)

// NewSimpleLogger creates a new simple logger
func NewSimpleLogger(level LogLevel) *SimpleLogger {
	return &SimpleLogger{
		logger: log.New(os.Stdout, "", 0),
		level:  level,
	}
}

func (l *SimpleLogger) Debug(msg string, fields ...any) {
	if l.level <= DebugLevel {
		l.log("DEBUG", msg, fields...)
	}
}

func (l *SimpleLogger) Info(msg string, fields ...any) {
	if l.level <= InfoLevel {
		l.log("INFO", msg, fields...)
	}
}

func (l *SimpleLogger) Error(msg string, fields ...any) {
	if l.level <= ErrorLevel {
		l.log("ERROR", msg, fields...)
	}
}

func (l *SimpleLogger) log(level, msg string, fields ...any) {
	timestamp := time.Now().Format("2006-01-02 15:04:05.000")
	output := fmt.Sprintf("[%s] %s: %s", timestamp, level, msg)

	if len(fields) > 0 {
		output += " |"
		for i := 0; i < len(fields); i += 2 {
			if i+1 < len(fields) {
				output += fmt.Sprintf(" %v=%v", fields[i], fields[i+1])
			}
		}
	}

	l.logger.Println(output)
}