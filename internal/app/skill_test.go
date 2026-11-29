package app

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/angelmsger/agent-cli-kit/skill"
)

func TestSkillInstallRefreshesExistingCopy(t *testing.T) {
	base := shortPrivateDir(t, "wc-skill-")
	dir := filepath.Join(base, "wecom-channel")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "SKILL.md")
	old := "version: 0.1.19\nold companion with a local edit\n"
	if err := os.WriteFile(file, []byte(old), 0644); err != nil {
		t.Fatal(err)
	}
	notes := filepath.Join(dir, "notes.md")
	if err := os.WriteFile(notes, []byte("personal"), 0644); err != nil {
		t.Fatal(err)
	}

	assertContent := func(path, want string) {
		t.Helper()
		got, err := os.ReadFile(path)
		if err != nil || string(got) != want {
			t.Fatalf("unexpected contents at %s: %v", path, err)
		}
	}
	checkSteps := func(loaded string, want ...string) {
		t.Helper()
		t.Setenv("WECOM_CHANNEL_SKILL_LOADED", loaded)
		code, out, stderr := run(t, "skill", "status", "--dir", base)
		var result struct {
			Steps []string `json:"next_steps"`
		}
		if code != 0 || json.Unmarshal([]byte(out), &result) != nil || !slices.Equal(result.Steps, want) {
			t.Fatal(code, out, stderr)
		}
	}
	const reload = "Reload the agent context after a CLI or Skill upgrade."
	checkSteps("0.1.19", "wecom-channel-cli skill install", reload)
	t.Setenv("WECOM_CHANNEL_CLI_READ_ONLY", "true")
	code, out, stderr := run(t, "skill", "install", "--dir", base, "--dry-run")
	if code != 0 || !strings.Contains(out, `"status": "planned"`) || !strings.Contains(out, `"alignment": "outdated"`) {
		t.Fatal(code, out, stderr)
	}
	assertContent(file, old)
	code, _, stderr = run(t, "skill", "install", "--dir", base)
	if code == 0 || !strings.Contains(stderr, "READONLY_BLOCKED") {
		t.Fatal(code, stderr)
	}
	assertContent(file, old)

	t.Setenv("WECOM_CHANNEL_CLI_READ_ONLY", "false")
	code, out, stderr = run(t, "skill", "install", "--dir", base)
	if code != 0 || !strings.Contains(out, `"alignment": "current"`) {
		t.Fatal(code, out, stderr)
	}
	code, embedded, stderr := run(t, "skill", "show")
	if code != 0 {
		t.Fatal(stderr)
	}
	assertContent(file, embedded)
	checkSteps("0.1.19", reload)
	checkSteps(skill.Version([]byte(embedded)))
	assertContent(notes, "personal")

	before, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	code, _, stderr = run(t, "skill", "install", "--dir", base, "--overwrite")
	after, err := os.Stat(file)
	if code != 0 || err != nil || !os.SameFile(before, after) {
		t.Fatalf("identical reinstall replaced the file: %s %v", stderr, err)
	}
}

func TestSkillInstallRefusesSymlink(t *testing.T) {
	base := shortPrivateDir(t, "wc-skill-")
	dir := filepath.Join(base, "wecom-channel")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(base, "personal.md")
	if err := os.WriteFile(other, []byte("personal"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(other, filepath.Join(dir, "SKILL.md")); err != nil {
		t.Fatal(err)
	}
	for _, flags := range [][]string{nil, {"--dry-run"}, {"--overwrite"}} {
		code, _, stderr := run(t, append([]string{"skill", "install", "--dir", base}, flags...)...)
		if code == 0 || !strings.Contains(stderr, "SKILL_EXISTS") {
			t.Fatal(code, stderr)
		}
	}
	if b, err := os.ReadFile(other); err != nil || string(b) != "personal" {
		t.Fatal("symlink target changed", err)
	}
}

func TestSkillInstallRequiresDetectedOrSelectedHost(t *testing.T) {
	base := shortPrivateDir(t, "wc-project-")
	t.Chdir(base)
	code, _, stderr := run(t, "skill", "install", "--project")
	if code == 0 || !strings.Contains(stderr, "SKILL_NO_AGENT") {
		t.Fatal(code, stderr)
	}
	for _, host := range []string{".cursor", ".gemini"} {
		dir := filepath.Join(base, host, "skills", "wecom-channel")
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "SKILL.md"), []byte("old"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	code, out, stderr := run(t, "skill", "install", "--project")
	if code != 0 || strings.Count(out, `"alignment": "current"`) != 2 {
		t.Fatal(code, out, stderr)
	}
}
