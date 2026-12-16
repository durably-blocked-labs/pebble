package objstorageprovider

import (
	"testing"

	"github.com/cockroachdb/pebble/internal/base"
	"github.com/cockroachdb/pebble/objstorage"
	"github.com/cockroachdb/pebble/objstorage/remote"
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
		"ExternalObjectsSnapshot": func(t *testing.T) {
			body := harness.NewT(t)
			finished := false
			harness.Run(t, harness.Trial{
				Test: body,
				Finished: func() bool { return finished },
				Setup: func(o *orchestrator.Orchestrator, _ orchestrator.Recorder) {
					o.AddNode(bubblesNode{}, func(*testing.T) {
						body.Body(func() { bubblesExternal(body) })
						finished = true
					})
				},
			})
		},
	})
}

func bubblesExternal(t *harness.T) {
	p := &provider{}
	locator := remote.Locator("benchmark")
	first := objstorage.ObjectMetadata{DiskFileNum: 1}
	first.Remote.Locator = locator
	first.Remote.CustomObjectName = "shared-object"
	second := first
	second.DiskFileNum = 2
	p.mu.Lock()
	p.mu.remote.addExternalObject(first)
	p.mu.remote.addExternalObject(second)
	p.mu.Unlock()
	got := p.GetExternalObjects(locator, "shared-object")
	done := make(chan struct{})
	go func() {
		p.mu.Lock()
		p.mu.remote.removeExternalObject(first)
		p.mu.Unlock()
		close(done)
	}()
	<-done
	require.Equal(t, []base.DiskFileNum{1, 2}, got, "GetExternalObjects result changed after removal")
}
