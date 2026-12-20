package lanes

// ArtifactPattern names the JUnit artifacts that the lane's shard jobs upload.
func ArtifactPattern(lane string) string {
	return "junit-xml--*shard*--" + lane + "-test"
}
