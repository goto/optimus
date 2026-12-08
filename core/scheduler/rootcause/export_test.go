package rootcause

import "github.com/goto/optimus/core/scheduler"

// SortBreachSourcesForTest exposes the breach-source ordering to the external test
// package, so the earliest-first rule and its tie-breaks can be tested in isolation.
func SortBreachSourcesForTest(sources []scheduler.EvidenceBreachSource) {
	sortBreachSources(sources)
}
