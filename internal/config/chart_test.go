package config

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"gopkg.in/yaml.v3"
)

// The Helm chart ships rules as a string in values.yaml and prepends
// local_replicas when the string does not set it (templates/_helpers.tpl).
// These tests keep the chart's rules, and the files the kind end-to-end test
// applies, valid for the strict parser, so a bad edit fails `go test` rather
// than a pod's startup.

const chartDir = "../../deploy/helm"

// localReplicasLine mirrors the regexMatch in the chart's "ratelimiter.rules".
var localReplicasLine = regexp.MustCompile(`(?m)^local_replicas\s*:`)

func chartRulesContent(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(chartDir, "ratelimiter", "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var values struct {
		Rules struct {
			Content string `yaml:"content"`
		} `yaml:"rules"`
	}
	if err := yaml.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	if values.Rules.Content == "" {
		t.Fatal("values.yaml has no rules.content")
	}
	return values.Rules.Content
}

func TestChartDefaultRulesParse(t *testing.T) {
	content := chartRulesContent(t)
	if localReplicasLine.MatchString(content) {
		t.Fatal("default rules set local_replicas, so the chart would not derive it from the replica count")
	}
	// What the chart renders for replicaCount: 2.
	rs, err := ParseRules([]byte("local_replicas: 2 # set by the Helm chart from the replica count\n" + content))
	if err != nil {
		t.Fatalf("rendered chart rules: %v", err)
	}
	if rs.LocalReplicas != 2 || rs.FailurePolicy != FailLocal {
		t.Fatalf("local_replicas=%d failure_policy=%s", rs.LocalReplicas, rs.FailurePolicy)
	}
	if len(rs.Rules) == 0 || rs.Default == nil {
		t.Fatal("chart rules have no rules or no default")
	}
}

func TestChartE2ERulesParse(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(chartDir, "ci", "rules-v2.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	rs, err := ParseRules(append([]byte("local_replicas: 2\n"), data...))
	if err != nil {
		t.Fatal(err)
	}
	if rs.Rules[0].Name != "reload-check" || rs.Rules[0].Limit != 1 {
		t.Fatalf("first rule = %+v, want reload-check with limit 1", rs.Rules[0])
	}
}

func TestLocalReplicasDetection(t *testing.T) {
	for in, want := range map[string]bool{
		"local_replicas: 3\nrules: []":           true,
		"rules: []\nlocal_replicas : 3":          true,
		"# local_replicas: 3\nrules: []":         false,
		"rules:\n  - local_replicas: 3":          false,
		"failure_policy: local # local_replicas": false,
	} {
		if got := localReplicasLine.MatchString(in); got != want {
			t.Errorf("%q: got %v, want %v", in, got, want)
		}
	}
}
