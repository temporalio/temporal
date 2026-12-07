package lanes

var Assign = assign

// Assigned returns the shard of every timed unit.
func (a *Assigner) Assigned() map[string]map[string]int { return a.assigned }
