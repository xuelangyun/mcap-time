//go:build !linux

package main

func launchInTerminalIfNeeded() (bool, error) {
	return false, nil
}
