// Package chaincfg is bcommon's chaincfg under its first import path.
//
// The package moved to github.com/lightwebinc/bcommon/chaincfg so that every
// application reads the chain through one implementation: the chain view,
// the header source and the tip, the settlement leg, and the miner fee
// policy. The names below are aliases, so a value of one package is a value
// of the other.
//
// Deprecated: import github.com/lightwebinc/bcommon/chaincfg. This path is
// kept for one release.
package chaincfg

import (
	"io"

	common "github.com/lightwebinc/bcommon/chaincfg"
)

// The types of bcommon's chaincfg.
type (
	// Spec is a program's chain configuration.
	Spec = common.Spec
	// View is what a program reads the chain through.
	View = common.View
	// Tip is the chain's tip.
	Tip = common.Tip
	// Funded is what a funding payment gave a pool.
	Funded = common.Funded
	// Line is one line of a view's report.
	Line = common.Line
)

// The errors of bcommon's chaincfg.
var (
	ErrSpec    = common.ErrSpec
	ErrUnmined = common.ErrUnmined
)

// Open builds the view a specification names.
func Open(s Spec) (*View, error) { return common.Open(s) }

// ReadBEEF reads a payment's BEEF from a file, or stdin for "-", as bytes
// or as hex.
func ReadBEEF(path string, stdin io.Reader) ([]byte, error) { return common.ReadBEEF(path, stdin) }
