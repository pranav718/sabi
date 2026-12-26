package release_test

import (
	"archive/tar"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

type releaseSizesManifest struct {
	Version   string                `json:"version"`
	Commit    string                `json:"commit"`
	Date      string                `json:"date"`
	Artifacts []releaseArtifactInfo `json:"artifacts"`
}

type releaseArtifactInfo struct {
	OS             string `json:"os"`
	Arch           string `json:"arch"`
	Archive        string `json:"archive"`
	SHA256         string `json:"sha256"`
	DownloadBytes  int64  `json:"download_bytes"`
	InstalledBytes int64  `json:"installed_bytes"`
}

func TestReleaseScriptAllTargetsAndChecksums(t *testing.T) {
	root := repoRoot(t)
	script := filepath.Join(root, "scripts", "release.sh")
	outDir := t.TempDir()

	const (
		wantVersion = "v0.1.0-test"
		wantCommit  = "deadbeef"
		wantDate    = "2026-12-25T10:00:00Z"
	)

	targets := []string{"linux/amd64", "linux/arm64", "darwin/amd64", "darwin/arm64"}
	if testing.Short() {
		targets = []string{runtime.GOOS + "/" + runtime.GOARCH}
	}

	cmd := exec.Command("sh", script)
	cmd.Dir = root
	cmd.Env = append(os.Environ(),
		"VERSION="+wantVersion,
		"COMMIT="+wantCommit,
		"DATE="+wantDate,
		"SOURCE_DATE_EPOCH=1798192800",
		"OUT_DIR="+outDir,
		"TARGETS="+strings.Join(targets, " "),
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("release.sh failed: %v\n%s", err, out)
	}

	rawSizes, err := os.ReadFile(filepath.Join(outDir, "release-sizes.json"))
	if err != nil {
		t.Fatalf("read release-sizes.json: %v", err)
	}
	var manifest releaseSizesManifest
	if err := json.Unmarshal(rawSizes, &manifest); err != nil {
		t.Fatalf("parse release-sizes.json: %v\n%s", err, rawSizes)
	}
	if manifest.Version != wantVersion || manifest.Commit != wantCommit || manifest.Date != wantDate {
		t.Fatalf("unexpected manifest metadata: %+v", manifest)
	}
	if len(manifest.Artifacts) != len(targets) {
		t.Fatalf("expected %d artifacts, got %d: %+v", len(targets), len(manifest.Artifacts), manifest.Artifacts)
	}

	sumsBytes, err := os.ReadFile(filepath.Join(outDir, "SHA256SUMS"))
	if err != nil {
		t.Fatalf("read SHA256SUMS: %v", err)
	}
	sums := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSpace(string(sumsBytes)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			t.Fatalf("malformed SHA256SUMS line %q", line)
		}
		sums[fields[1]] = fields[0]
	}
	if len(sums) != len(targets) {
		t.Fatalf("expected %d checksum entries, got %d", len(targets), len(sums))
	}

	expectedTargets := make(map[string]bool, len(targets))
	for _, target := range targets {
		expectedTargets[target] = false
	}

	var hostArchive string
	for _, art := range manifest.Artifacts {
		targetKey := art.OS + "/" + art.Arch
		if _, ok := expectedTargets[targetKey]; !ok {
			t.Fatalf("unexpected target %q", targetKey)
		}
		expectedTargets[targetKey] = true

		wantName := fmt.Sprintf("sabi_%s_%s_%s.tar.gz", wantVersion, art.OS, art.Arch)
		if art.Archive != wantName {
			t.Fatalf("archive name = %q, want %q", art.Archive, wantName)
		}
		archivePath := filepath.Join(outDir, art.Archive)
		fi, err := os.Stat(archivePath)
		if err != nil {
			t.Fatalf("stat %s: %v", archivePath, err)
		}
		if art.DownloadBytes <= 0 || art.DownloadBytes != fi.Size() {
			t.Fatalf("%s download_bytes = %d, file size = %d", art.Archive, art.DownloadBytes, fi.Size())
		}
		if art.InstalledBytes <= art.DownloadBytes {
			t.Fatalf("%s expected installed_bytes (%d) > download_bytes (%d)", art.Archive, art.InstalledBytes, art.DownloadBytes)
		}

		gotDigest := fileSHA256(t, archivePath)
		if gotDigest != art.SHA256 {
			t.Fatalf("%s manifest sha256 = %s, actual = %s", art.Archive, art.SHA256, gotDigest)
		}
		if sums[art.Archive] != gotDigest {
			t.Fatalf("%s SHA256SUMS = %s, actual = %s", art.Archive, sums[art.Archive], gotDigest)
		}

		binSize := inspectArchiveBinary(t, archivePath)
		if binSize != art.InstalledBytes {
			t.Fatalf("%s archived sabi size = %d, manifest installed_bytes = %d", art.Archive, binSize, art.InstalledBytes)
		}

		if art.OS == runtime.GOOS && art.Arch == runtime.GOARCH {
			hostArchive = archivePath
		}
		t.Logf("%s: download=%d bytes, installed=%d bytes, sha256=%s", targetKey, art.DownloadBytes, art.InstalledBytes, art.SHA256[:12])
	}

	for target, seen := range expectedTargets {
		if !seen {
			t.Fatalf("missing target %s in release artifacts", target)
		}
	}

	if hostArchive == "" {
		t.Skipf("host target %s/%s not in release matrix", runtime.GOOS, runtime.GOARCH)
	}
	extractDir := t.TempDir()
	hostBin := extractArchiveBinary(t, hostArchive, extractDir)
	out, err := runSabiCLI(t, hostBin, nil, "version")
	if err != nil {
		t.Fatalf("extracted sabi version failed: %v\n%s", err, out)
	}
	wantLine := fmt.Sprintf("sabi %s (commit: %s, built: %s)", wantVersion, wantCommit, wantDate)
	if strings.TrimSpace(out) != wantLine {
		t.Fatalf("sabi version = %q, want %q", strings.TrimSpace(out), wantLine)
	}
	t.Run("packaged-checkout", func(t *testing.T) {
		checkQuickstart(t, hostBin)
	})
}

func fileSHA256(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func inspectArchiveBinary(t *testing.T, archivePath string) int64 {
	t.Helper()
	f, err := os.Open(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("gzip %s: %v", archivePath, err)
	}
	defer gr.Close()
	tr := tar.NewReader(gr)
	var found bool
	var size int64
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("tar %s: %v", archivePath, err)
		}
		if hdr.Name == "sabi" {
			found = true
			size = hdr.Size
			if hdr.Mode&0o111 == 0 {
				t.Fatalf("%s: sabi binary is not executable (mode %o)", archivePath, hdr.Mode)
			}
			continue
		}
		t.Fatalf("%s: unexpected archive entry %q", archivePath, hdr.Name)
	}
	if !found {
		t.Fatalf("%s: missing sabi binary entry", archivePath)
	}
	return size
}

func extractArchiveBinary(t *testing.T, archivePath, destDir string) string {
	t.Helper()
	f, err := os.Open(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer gr.Close()
	tr := tar.NewReader(gr)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if hdr.Name == "sabi" {
			dst := filepath.Join(destDir, "sabi")
			out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.Copy(out, tr); err != nil {
				_ = out.Close()
				t.Fatal(err)
			}
			if err := out.Close(); err != nil {
				t.Fatal(err)
			}
			return dst
		}
	}
	t.Fatalf("sabi binary not found in %s", archivePath)
	return ""
}

func TestReleaseScriptValidationFailurePropagationAndMakeOverrides(t *testing.T) {
	root := repoRoot(t)
	script := filepath.Join(root, "scripts", "release.sh")
	hostTarget := runtime.GOOS + "/" + runtime.GOARCH

	// 1. Reject metadata containing embedded newlines, control characters, spaces, or quotes.
	for _, tc := range []struct {
		name string
		env  []string
	}{
		{name: "version-newline", env: []string{"VERSION=v1.0.0\nbad", "COMMIT=abc1234", "DATE=2026-12-25T10:00:00Z"}},
		{name: "commit-newline-linker-flag", env: []string{"VERSION=v1.0.0", "COMMIT=abc\n-s", "DATE=2026-12-25T10:00:00Z"}},
		{name: "commit-space", env: []string{"VERSION=v1.0.0", "COMMIT=abc 123", "DATE=2026-12-25T10:00:00Z"}},
		{name: "date-quote", env: []string{"VERSION=v1.0.0", "COMMIT=abc1234", `DATE=2026"bad`}},
		{name: "epoch-non-numeric", env: []string{"VERSION=v1.0.0", "COMMIT=abc1234", "SOURCE_DATE_EPOCH=notanumber"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outDir := t.TempDir()
			cmd := exec.Command("sh", script)
			cmd.Dir = root
			cmd.Env = append(os.Environ(), append(tc.env, "OUT_DIR="+outDir, "TARGETS="+hostTarget)...)
			if out, err := cmd.CombinedOutput(); err == nil {
				t.Fatalf("expected release.sh to reject %s, succeeded:\n%s", tc.name, out)
			}
		})
	}

	// 1b. SOURCE_DATE_EPOCH=0 must resolve reproducibly to 1970-01-01T00:00:00Z.
	t.Run("source-date-epoch-zero", func(t *testing.T) {
		outA := t.TempDir()
		outB := t.TempDir()
		runZero := func(outDir string) (releaseSizesManifest, string) {
			cmd := exec.Command("sh", script)
			cmd.Dir = root
			cmd.Env = append(stripEnvKeys(os.Environ(), "DATE", "SOURCE_DATE_EPOCH"),
				"VERSION=v0.1.0-epoch0",
				"COMMIT=deadbeef",
				"SOURCE_DATE_EPOCH=0",
				"OUT_DIR="+outDir,
				"TARGETS="+hostTarget,
			)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("release.sh with SOURCE_DATE_EPOCH=0 failed: %v\n%s", err, out)
			}
			raw, err := os.ReadFile(filepath.Join(outDir, "release-sizes.json"))
			if err != nil {
				t.Fatal(err)
			}
			var m releaseSizesManifest
			if err := json.Unmarshal(raw, &m); err != nil {
				t.Fatal(err)
			}
			sums, err := os.ReadFile(filepath.Join(outDir, "SHA256SUMS"))
			if err != nil {
				t.Fatal(err)
			}
			return m, string(sums)
		}
		mA, sumsA := runZero(outA)
		mB, sumsB := runZero(outB)
		if mA.Date != "1970-01-01T00:00:00Z" || mB.Date != "1970-01-01T00:00:00Z" {
			t.Fatalf("SOURCE_DATE_EPOCH=0 dates = (%q, %q), want 1970-01-01T00:00:00Z", mA.Date, mB.Date)
		}
		if sumsA != sumsB {
			t.Fatalf("SOURCE_DATE_EPOCH=0 not reproducible:\nA:\n%s\nB:\n%s", sumsA, sumsB)
		}
	})

	// 1c. A failed multi-target build must not overwrite previously published archives or break SHA256SUMS.
	t.Run("failed-multi-target-preserves-existing", func(t *testing.T) {
		outDir := t.TempDir()
		okCmd := exec.Command("sh", script)
		okCmd.Dir = root
		okCmd.Env = append(os.Environ(),
			"VERSION=v0.1.0-keep",
			"COMMIT=1111111",
			"DATE=2026-12-25T10:00:00Z",
			"SOURCE_DATE_EPOCH=1798192800",
			"OUT_DIR="+outDir,
			"TARGETS="+hostTarget,
		)
		if out, err := okCmd.CombinedOutput(); err != nil {
			t.Fatalf("initial release.sh failed: %v\n%s", err, out)
		}
		archiveName := fmt.Sprintf("sabi_v0.1.0-keep_%s_%s.tar.gz", runtime.GOOS, runtime.GOARCH)
		beforeDigest := fileSHA256(t, filepath.Join(outDir, archiveName))
		beforeSums, err := os.ReadFile(filepath.Join(outDir, "SHA256SUMS"))
		if err != nil {
			t.Fatal(err)
		}

		failCmd := exec.Command("sh", script)
		failCmd.Dir = root
		failCmd.Env = append(os.Environ(),
			"VERSION=v0.1.0-keep",
			"COMMIT=2222222",
			"DATE=2026-12-25T10:00:00Z",
			"SOURCE_DATE_EPOCH=1798192800",
			"OUT_DIR="+outDir,
			"TARGETS="+hostTarget+" fakeos/fakearch",
		)
		if out, err := failCmd.CombinedOutput(); err == nil {
			t.Fatalf("expected failed multi-target build to exit non-zero, succeeded:\n%s", out)
		}
		afterDigest := fileSHA256(t, filepath.Join(outDir, archiveName))
		afterSums, err := os.ReadFile(filepath.Join(outDir, "SHA256SUMS"))
		if err != nil {
			t.Fatal(err)
		}
		if afterDigest != beforeDigest || string(afterSums) != string(beforeSums) {
			t.Fatalf("failed multi-target build mutated existing release: digest %s->%s", beforeDigest, afterDigest)
		}

		// Duplicate targets must also fail before mutating the existing release.
		dupCmd := exec.Command("sh", script)
		dupCmd.Dir = root
		dupCmd.Env = append(os.Environ(),
			"VERSION=v0.1.0-keep",
			"COMMIT=3333333",
			"DATE=2026-12-25T10:00:00Z",
			"SOURCE_DATE_EPOCH=1798192800",
			"OUT_DIR="+outDir,
			"TARGETS="+hostTarget+","+hostTarget,
		)
		if out, err := dupCmd.CombinedOutput(); err == nil {
			t.Fatalf("expected duplicate targets to fail, succeeded:\n%s", out)
		}
		if d := fileSHA256(t, filepath.Join(outDir, archiveName)); d != beforeDigest {
			t.Fatalf("duplicate target failure mutated existing archive: %s != %s", d, beforeDigest)
		}
		if s, err := os.ReadFile(filepath.Join(outDir, "SHA256SUMS")); err != nil || string(s) != string(beforeSums) {
			t.Fatalf("duplicate target failure mutated SHA256SUMS: err=%v", err)
		}
	})

	// 2. Failing tar or hash command must fail release.sh and leave no manifests.
	for _, failTool := range []string{"tar", "hash"} {
		t.Run("fail-"+failTool, func(t *testing.T) {
			fakeBin := t.TempDir()
			outDir := t.TempDir()
			if failTool == "tar" {
				stub := "#!/bin/sh\nif [ \"${1:-}\" = \"--version\" ]; then echo 'bsdtar'; exit 0; fi\nexit 1\n"
				if err := os.WriteFile(filepath.Join(fakeBin, "tar"), []byte(stub), 0o755); err != nil {
					t.Fatal(err)
				}
			} else {
				stub := "#!/bin/sh\nexit 1\n"
				for _, name := range []string{"sha256sum", "shasum"} {
					if err := os.WriteFile(filepath.Join(fakeBin, name), []byte(stub), 0o755); err != nil {
						t.Fatal(err)
					}
				}
			}
			cmd := exec.Command("sh", script)
			cmd.Dir = root
			cmd.Env = append(replaceEnv(os.Environ(), "PATH", fakeBin+string(os.PathListSeparator)+os.Getenv("PATH")),
				"VERSION=v0.1.0-fail",
				"COMMIT=deadbeef",
				"DATE=2026-12-25T10:00:00Z",
				"SOURCE_DATE_EPOCH=1798192800",
				"OUT_DIR="+outDir,
				"TARGETS="+hostTarget,
			)
			if out, err := cmd.CombinedOutput(); err == nil {
				t.Fatalf("expected release.sh to fail when %s fails, succeeded:\n%s", failTool, out)
			}
			for _, name := range []string{"SHA256SUMS", "release-sizes.json"} {
				if _, err := os.Stat(filepath.Join(outDir, name)); err == nil {
					t.Fatalf("expected %s absent after %s failure", name, failTool)
				}
			}
		})
	}

	// 3. Verify `make -n release` preserves env overrides and does not clobber SOURCE_DATE_EPOCH.
	if makePath, err := exec.LookPath("make"); err == nil {
		cmd1 := exec.Command(makePath, "-n", "release")
		cmd1.Dir = root
		cmd1.Env = append(stripEnvKeys(os.Environ(), "VERSION", "COMMIT", "DATE"), "SOURCE_DATE_EPOCH=1798192800")
		out1, err := cmd1.CombinedOutput()
		if err != nil {
			t.Fatalf("make -n release (SOURCE_DATE_EPOCH): %v\n%s", err, out1)
		}
		if strings.Contains(string(out1), "DATE=") || strings.Contains(string(out1), "VERSION=") || strings.Contains(string(out1), "COMMIT=") {
			t.Fatalf("make -n release should defer unset metadata to release.sh, got:\n%s", out1)
		}

		cmd2 := exec.Command(makePath, "-n", "release")
		cmd2.Dir = root
		cmd2.Env = append(stripEnvKeys(os.Environ(), "VERSION", "COMMIT", "DATE"), "VERSION=v9.9.9-env", "COMMIT=cafebabe")
		out2, err := cmd2.CombinedOutput()
		if err != nil {
			t.Fatalf("make -n release (env overrides): %v\n%s", err, out2)
		}
		if !strings.Contains(string(out2), `VERSION="v9.9.9-env"`) || !strings.Contains(string(out2), `COMMIT="cafebabe"`) {
			t.Fatalf("make -n release dropped env overrides, got:\n%s", out2)
		}
	}
}

func replaceEnv(env []string, key, val string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	for _, kv := range env {
		if strings.HasPrefix(kv, prefix) {
			continue
		}
		out = append(out, kv)
	}
	return append(out, prefix+val)
}

func stripEnvKeys(env []string, keys ...string) []string {
	drop := make(map[string]bool, len(keys))
	for _, k := range keys {
		drop[k] = true
	}
	out := make([]string, 0, len(env))
	for _, kv := range env {
		if k, _, ok := strings.Cut(kv, "="); ok && drop[k] {
			continue
		}
		out = append(out, kv)
	}
	return out
}
