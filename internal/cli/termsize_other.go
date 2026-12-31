//go:build !linux && !darwin

package cli

import "io"

func terminalWidth(io.Writer) int { return 80 }
