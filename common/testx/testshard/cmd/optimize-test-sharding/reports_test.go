package main

import (
	"archive/zip"
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReportDurationsByPackage(t *testing.T) {
	t.Parallel()
	var data bytes.Buffer
	archive := zip.NewWriter(&data)
	report, err := archive.Create("junit.xml")
	require.NoError(t, err)
	_, err = report.Write([]byte(`<testsuites>
	  <testsuite name="example.com/one">
	    <testcase name="TestSuite" time="20" />
	    <testcase name="TestSuite/TestMethod" time="15" />
	    <testcase name="TestSuite/TestMethod/nested (retry 1)" time="4" />
	    <testcase name="TestSuite/TestMethod/nested (final)" time="3" />
	    <testcase name="TestSuite/TestMethod/skip" time="30"><skipped/></testcase>
	  </testsuite>
	  <testsuite name="other">
	    <testcase classname="example.com/two" name="TestSuite/TestMethod" time="7" />
	    <testcase classname="unconfigured" name="TestIgnored" time="60" />
	  </testsuite>
	</testsuites>`))
	require.NoError(t, err)
	require.NoError(t, archive.Close())
	reader, err := zip.NewReader(bytes.NewReader(data.Bytes()), int64(data.Len()))
	require.NoError(t, err)

	durations, err := reportDurations(reader.File, []string{"example.com/one", "example.com/two"}, 2)
	require.NoError(t, err)
	require.Equal(t, map[testUnit]float64{
		{"example.com/one", "TestSuite/TestMethod"}: 4,
		{"example.com/two", "TestSuite/TestMethod"}: 7,
	}, durations)
}

func TestReadSingleSuite(t *testing.T) {
	t.Parallel()
	observed := map[string]map[string]float64{"example.com/one": {}}
	err := readReport(strings.NewReader(`<testsuite name="example.com/one"><testcase name="TestOne" time="2"/></testsuite>`), observed)
	require.NoError(t, err)
	require.Equal(t, map[string]float64{"TestOne": 2}, observed["example.com/one"])
}

func TestSelectArtifactsKeepsLatestAttempt(t *testing.T) {
	t.Parallel()
	old := artifact{ID: 1, Name: "junit-xml--10--job--1--db-shard0--functional-test"}
	current := artifact{ID: 2, Name: "junit-xml--10--job--2--db-shard0--functional-test"}
	other := artifact{ID: 3, Name: "junit-xml--10--job--1--db-shard1--functional-test"}
	ignored := artifact{ID: 4, Name: "junit-xml--10--job--1--unit-test"}
	require.ElementsMatch(t, []artifact{current, other}, selectArtifacts([]artifact{old, ignored, current, other}, "junit-xml--*--functional-test"))
}

func TestValidateShardArtifacts(t *testing.T) {
	t.Parallel()
	require.ErrorContains(t, validateShardArtifacts([]artifact{
		{Name: "cds-integration-junit-0"},
	}, 2), "expected 2 shard artifacts, found 1")
	require.NoError(t, validateShardArtifacts([]artifact{
		{Name: "cds-integration-junit-0"},
		{Name: "cds-integration-junit-1"},
	}, 2))
	require.NoError(t, validateShardArtifacts([]artifact{
		{Name: "junit-xml--10--11--2--cass-es--shard0--functional-test"},
		{Name: "junit-xml--10--12--2--cass-es--shard1--functional-test"},
	}, 2))
	require.ErrorContains(t, validateShardArtifacts([]artifact{
		{Name: "junit-shard0-attempt1"},
		{Name: "junit-shard0-attempt2"},
	}, 2), "multiple artifacts for shard 0")
	require.ErrorContains(t, validateShardArtifacts([]artifact{
		{Name: "junit-0"},
		{Name: "junit-2"},
	}, 2), "shard index outside [0, 2)")
	require.ErrorContains(t, validateShardArtifacts([]artifact{
		{Name: "junit-0"},
		{Name: "junit-report"},
	}, 2), "missing a shard index")
}
