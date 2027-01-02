package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
)

type mcpInstallOptions struct {
	client     string
	addr       string
	configPath string
	binaryPath string
	dryRun     bool
}

func newMCPInstallCmd() *cobra.Command {
	var opts mcpInstallOptions
	cmd := &cobra.Command{
		Use:   "install",
		Short: "Configure Sabi's read-only MCP server in Claude Code, Cursor, or Codex",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runMCPInstall(cmd.OutOrStdout(), opts)
		},
	}
	f := cmd.Flags()
	f.StringVar(&opts.client, "client", "generic", "Target MCP client: claude, cursor, codex, or generic")
	f.StringVar(&opts.addr, "addr", defaultCLIAddr, "Sabi HTTP API base URL")
	f.StringVar(&opts.configPath, "config", "", "Override the target client's config file path")
	f.StringVar(&opts.binaryPath, "binary", "", "Override the sabi executable path (defaults to the running binary)")
	f.BoolVar(&opts.dryRun, "dry-run", false, "Print the resulting config without writing to disk")
	return cmd
}

func validateMCPAddr(raw string) (string, error) {
	normalized := normalizeBaseURL(raw)
	u, err := url.Parse(normalized)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || u.ForceQuery || u.RawQuery != "" || strings.Contains(raw, "#") {
		return "", errors.New("--addr must be an HTTP or HTTPS base URL without credentials, query or fragment")
	}
	return normalized, nil
}

func resolveSabiBinary(override string) (string, error) {
	if strings.TrimSpace(override) != "" {
		return filepath.Abs(strings.TrimSpace(override))
	}
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		return resolved, nil
	}
	return exe, nil
}

func runMCPInstall(out io.Writer, opts mcpInstallOptions) error {
	addr, err := validateMCPAddr(opts.addr)
	if err != nil {
		return err
	}
	bin, err := resolveSabiBinary(opts.binaryPath)
	if err != nil {
		return fmt.Errorf("resolve sabi binary path: %w", err)
	}
	args := []string{"mcp", "--addr", addr}

	clientName := strings.ToLower(strings.TrimSpace(opts.client))
	switch clientName {
	case "", "generic":
		snippet := map[string]any{
			"mcpServers": map[string]any{
				"sabi": map[string]any{
					"command": bin,
					"args":    args,
				},
			},
		}
		encoded, err := json.MarshalIndent(snippet, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "%s\n", encoded)
		return err

	case "claude", "cursor":
		path, err := defaultMCPConfigPath(clientName, opts.configPath)
		if err != nil {
			return err
		}
		updated, err := updateJSONMCPConfig(path, bin, args)
		if err != nil {
			return err
		}
		if opts.dryRun {
			_, err = fmt.Fprintf(out, "# %s\n%s", path, updated)
			return err
		}
		if err := atomicWriteFile(path, updated, 0o600); err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "configured sabi MCP server for %s in %s\n", clientName, path)
		return err

	case "codex":
		path, err := defaultMCPConfigPath(clientName, opts.configPath)
		if err != nil {
			return err
		}
		updated, err := updateCodexTOMLMCPConfig(path, bin, args)
		if err != nil {
			return err
		}
		if opts.dryRun {
			_, err = fmt.Fprintf(out, "# %s\n%s", path, updated)
			return err
		}
		if err := atomicWriteFile(path, updated, 0o600); err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "configured sabi MCP server for codex in %s\n", path)
		return err

	default:
		return fmt.Errorf("unsupported --client %q: expected claude, cursor, codex, or generic", opts.client)
	}
}

func defaultMCPConfigPath(clientName, override string) (string, error) {
	if strings.TrimSpace(override) != "" {
		return filepath.Abs(strings.TrimSpace(override))
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	switch clientName {
	case "claude":
		return filepath.Join(home, ".claude.json"), nil
	case "cursor":
		return filepath.Join(home, ".cursor", "mcp.json"), nil
	case "codex":
		return filepath.Join(home, ".codex", "config.toml"), nil
	default:
		return "", fmt.Errorf("unknown client %q", clientName)
	}
}

func updateJSONMCPConfig(path, bin string, args []string) ([]byte, error) {
	root := map[string]any{}
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if len(strings.TrimSpace(string(data))) > 0 {
		if err := json.Unmarshal(data, &root); err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}
	}
	servers, ok := root["mcpServers"].(map[string]any)
	if !ok || servers == nil {
		servers = map[string]any{}
		root["mcpServers"] = servers
	}
	servers["sabi"] = map[string]any{
		"command": bin,
		"args":    args,
	}
	encoded, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(encoded, '\n'), nil
}

func updateCodexTOMLMCPConfig(path, bin string, args []string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	var quotedArgs []string
	for _, a := range args {
		quotedArgs = append(quotedArgs, strconv.Quote(a))
	}
	block := fmt.Sprintf("[mcp_servers.sabi]\ncommand = %s\nargs = [%s]\n",
		strconv.Quote(bin), strings.Join(quotedArgs, ", "))

	existing := string(data)
	if existing == "" {
		return []byte(block), nil
	}
	lines := strings.Split(strings.TrimRight(existing, "\n"), "\n")
	var out []string
	replaced := false
	inSabi := false
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
			if inSabi {
				inSabi = false
			}
			if trimmed == "[mcp_servers.sabi]" {
				inSabi = true
				if !replaced {
					out = append(out, strings.TrimRight(block, "\n"))
					replaced = true
				}
				continue
			}
		}
		if inSabi {
			continue
		}
		out = append(out, line)
	}
	if !replaced {
		if len(out) > 0 && strings.TrimSpace(out[len(out)-1]) != "" {
			out = append(out, "")
		}
		out = append(out, strings.TrimRight(block, "\n"))
	}
	return []byte(strings.Join(out, "\n") + "\n"), nil
}

func atomicWriteFile(path string, content []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".sabi-mcp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(content); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpPath, path)
}
