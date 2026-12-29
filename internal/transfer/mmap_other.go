//go:build !linux && !darwin

package transfer

import "os"

// mappedFile is Linux and macOS only; elsewhere files are written with WriteAt.
type mappedFile struct{}

func mapFile(*os.File, uint64) (*mappedFile, error) { return nil, errNoMap }

func (*mappedFile) WriteAt([]byte, int64) (int, error) { return 0, errNoMap }
func (*mappedFile) Sync() error                        { return errNoMap }
func (*mappedFile) Close() error                       { return nil }
