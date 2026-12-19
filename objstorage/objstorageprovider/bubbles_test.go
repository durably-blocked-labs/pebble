package objstorageprovider

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/internal/base"
	"github.com/cockroachdb/pebble/objstorage"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/shubhaankar/synctest/orchestrator"
	"github.com/shubhaankar/synctest/psearch/harness"
	"github.com/stretchr/testify/require"
)

type bubblesNode struct{}

func (bubblesNode) Addr() string                         { return "pebble" }
func (bubblesNode) Outbox() <-chan *orchestrator.PendingOp { return nil }
func (bubblesNode) PublicationPolicy() string              { return orchestrator.AttachedPublicationV1 }
func (bubblesNode) PendingPublications() int               { return 0 }

func TestPsearch(t *testing.T) {
	harness.Tests(t, map[string]func(*testing.T){
		"VFSSyncDurability": func(t *testing.T) {
			body := harness.NewT(t)
			finished := false
			harness.Run(t, harness.Trial{
				Test: body,
				Finished: func() bool { return finished },
				Setup: func(o *orchestrator.Orchestrator, _ orchestrator.Recorder) {
					o.AddNode(bubblesNode{}, func(*testing.T) {
						body.Body(func() { bubblesSync(body) })
						finished = true
					})
				},
			})
		},
	})
}

type bubblesSyncFile struct {
	vfs.File
	entered chan struct{}
	release chan struct{}
	once sync.Once
	completed atomic.Bool
}

func (f *bubblesSyncFile) Sync() error {
	f.once.Do(func() { close(f.entered) })
	<-f.release
	err := f.File.Sync()
	if err == nil {
		f.completed.Store(true)
	}
	return err
}

func bubblesSync(t *harness.T) {
	fs := vfs.NewMem()
	st := DefaultSettings(fs, "")
	p, err := Open(st)
	require.NoError(t, err)
	defer func() { require.NoError(t, p.Close()) }()
	w, _, err := p.Create(context.Background(), base.FileTypeTable, 1, objstorage.CreateOptions{})
	require.NoError(t, err)
	require.NoError(t, w.Finish())
	prov := p.(*provider)
	dir := &bubblesSyncFile{
		File: prov.fsDir,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	prov.fsDir = dir
	first := make(chan error, 1)
	go func() { first <- p.Sync() }()
	<-dir.entered
	go func() {
		time.Sleep(time.Millisecond)
		close(dir.release)
	}()
	err = p.Sync()
	durableOnReturn := dir.completed.Load()
	require.NoError(t, <-first)
	require.NoError(t, err)
	require.True(t, durableOnReturn, "Sync returned before directory durability")
}
