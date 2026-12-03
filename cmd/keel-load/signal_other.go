//go:build !unix

package main

import "errors"

func pause(int) error  { return errors.New("pausing a process is not supported on this platform") }
func resume(int) error { return errors.New("resuming a process is not supported on this platform") }
