package suitecontexts

import . "context"

type embeddedSuite struct{ *testSuite }

var _ = TODO() // want "use s.Context\\(\\) instead of context.TODO"
