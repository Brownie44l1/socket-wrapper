//go:build linux
// +build linux

package net

// TimeoutError implements net.Error for timeout detection
type TimeoutError struct{}

func (e *TimeoutError) Error() string   { return "i/o timeout" }
func (e *TimeoutError) Timeout() bool   { return true }
func (e *TimeoutError) Temporary() bool { return true }

// Ensure TimeoutError implements error interface
var _ error = (*TimeoutError)(nil)