package pebble

import (
	"testing"

	"github.com/shubhaankar/synctest/orchestrator"
	"github.com/shubhaankar/synctest/psearch/harness"
	"github.com/stretchr/testify/require"
)

type bubblesNode struct{}

func (bubblesNode) Addr() string                           { return "pebble" }
func (bubblesNode) Outbox() <-chan *orchestrator.PendingOp { return nil }
func (bubblesNode) PublicationPolicy() string              { return orchestrator.AttachedPublicationV1 }
func (bubblesNode) PendingPublications() int               { return 0 }

func TestPsearch(t *testing.T) {
	harness.Tests(t, map[string]func(*testing.T){
		"BatchResetApplied": func(t *testing.T) {
			body := harness.NewT(t)
			finished := false
			harness.Run(t, harness.Trial{
				Test:     body,
				Finished: func() bool { return finished },
				Setup: func(o *orchestrator.Orchestrator, _ orchestrator.Recorder) {
					o.AddNode(bubblesNode{}, func(*testing.T) {
						body.Body(func() {
							b := &Batch{}
							b.applied = 1
							b.Reset()
							require.Equal(body, uint32(0), b.applied, "Reset must clear applied flag")
						})
						finished = true
					})
				},
			})
		},
	})
}
