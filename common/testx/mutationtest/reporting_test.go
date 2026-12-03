package mutationtest

func (s *mutationSuite) TestCampaignVerdictPrecedence() {
	testCases := []struct {
		name         string
		stats        mutationRunStats
		wantVerdict  mutationCampaignVerdict
		wantExitCode int
	}{
		{name: "all killed", stats: mutationRunStats{killed: 1}, wantVerdict: campaignClean, wantExitCode: exitMutationKilled},
		{name: "survived", stats: mutationRunStats{survived: 1}, wantVerdict: campaignFindings, wantExitCode: exitMutationSurvived},
		{name: "uncovered", stats: mutationRunStats{uncovered: 1}, wantVerdict: campaignFindings, wantExitCode: exitMutationSurvived},
		{name: "skipped precedes findings", stats: mutationRunStats{skipped: 1, survived: 1, uncovered: 1}, wantVerdict: campaignIncomplete, wantExitCode: exitMutationSkipped},
	}
	for _, testCase := range testCases {
		s.Run(testCase.name, func(s *mutationSuite) {
			verdict := campaignVerdictForStats(testCase.stats)
			s.Equal(testCase.wantVerdict, verdict)
			s.Equal(testCase.wantExitCode, campaignExitCode(verdict))
		})
	}
}
