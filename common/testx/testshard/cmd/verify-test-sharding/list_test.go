package main

func (s *verifySuite) TestListCommands() {
	const pkg, binary = "example.com/lane", "/tmp/lane.test"
	const units, manifest = "/tmp/units.tsv", "/repo/.github/test-shard.yml"
	for _, tc := range []struct {
		name string
		tags []string
		env  []string

		wantBuild []string
		wantDir   []string
		wantEnv   []string
	}{
		{
			name:      "no tags or shard settings",
			env:       []string{"PATH=/bin"},
			wantBuild: []string{"test", "-c", "-o", binary, pkg},
			wantDir:   []string{"list", "-f", "{{.Dir}}", pkg},
			wantEnv:   []string{"PATH=/bin", "TESTSHARD_LIST_FILE=" + units, "TESTSHARD_CONFIG_FILE=" + manifest},
		},
		{
			name:      "tags and inherited shard settings",
			tags:      []string{"disable_grpc_modules", "test_dep"},
			env:       []string{"TESTSHARD_COUNT=4", "TESTSHARD_INDEX=0", "TESTSHARD_LIST_FILE=old.tsv", "TESTSHARD_CONFIG_FILE=old.yml", "OTHER=a=b"},
			wantBuild: []string{"test", "-c", "-tags", "disable_grpc_modules,test_dep", "-o", binary, pkg},
			wantDir:   []string{"list", "-tags", "disable_grpc_modules,test_dep", "-f", "{{.Dir}}", pkg},
			wantEnv:   []string{"OTHER=a=b", "TESTSHARD_LIST_FILE=" + units, "TESTSHARD_CONFIG_FILE=" + manifest},
		},
	} {
		s.Run(tc.name, func(s *verifySuite) {
			s.Equal(tc.wantBuild, testBuildArgs(pkg, tc.tags, binary))
			s.Equal(tc.wantDir, packageDirArgs(pkg, tc.tags))
			s.Equal(tc.wantEnv, listEnv(tc.env, units, manifest))
		})
	}
}
