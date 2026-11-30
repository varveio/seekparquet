// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package local

// Internals for the external tests (local_test), which use
// internal/samples, itself built on this package.
var (
	DirSyncSupported = &dirSyncSupported
	PartPath         = partPath
	CheckInstalled   = checkInstalled
)

const ReadRows = readRows

type Step = step

const (
	StepWriteManifest = stepWriteManifest
	StepSyncFile      = stepSyncFile
	StepRename        = stepRename

	StepSyncDir = stepSyncDir
)

// SetInject sets the fault hook; nil removes it.
func SetInject(f func(s Step, path string) error) { inject = f }
