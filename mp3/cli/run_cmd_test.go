//Created using Claude Opus 5.5
package main

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// setupDataDir moves the test into a fresh temp dir containing an empty data/ folder.
func setupDataDir(t *testing.T) {
	t.Helper()
	t.Chdir(t.TempDir()) // restored automatically after the test
	if err := os.Mkdir("data", 0755); err != nil {
		t.Fatalf("setup: %v", err)
	}
}

func TestReadData(t *testing.T) {
	setupDataDir(t)

	content := []byte("hello world")
	if err := os.WriteFile(filepath.Join("data", "local.txt"), content, 0644); err != nil {
		t.Fatalf("setup: %v", err)
	}
	if err := os.WriteFile(filepath.Join("data", "empty.txt"), nil, 0644); err != nil {
		t.Fatalf("setup: %v", err)
	}
	// Exists in the working dir but NOT in data/, so a correct ReadData must not find it
	if err := os.WriteFile("decoy.txt", []byte("wrong file"), 0644); err != nil {
		t.Fatalf("setup: %v", err)
	}

	tests := []struct {
		name     string
		command  string
		wantData []byte
		wantErr  error // nil means no error expected
	}{
		{"put reads file from data dir", "put remote.txt local.txt", content, nil},
		{"put empty file", "put remote.txt empty.txt", []byte{}, nil},
		{"put missing file", "put remote.txt nope.txt", []byte{}, fs.ErrNotExist},
		{"put does not read outside data dir", "put remote.txt decoy.txt", []byte{}, fs.ErrNotExist},
		{"get ignores file", "get remote.txt local.txt", []byte{}, nil},
		{"put wrong arg count", "put local.txt", []byte{}, nil},
		{"empty command", "", []byte{}, nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ReadData(tc.command)

			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
			} else if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}

			if got.Command != tc.command {
				t.Errorf("Command = %q, want %q", got.Command, tc.command)
			}
			if !bytes.Equal(got.Data, tc.wantData) {
				t.Errorf("Data = %q, want %q", got.Data, tc.wantData)
			}
		})
	}
}

func TestReadDataNoDataDir(t *testing.T) {
	t.Chdir(t.TempDir()) // no data/ folder created
	if err := os.WriteFile("local.txt", []byte("hello"), 0644); err != nil {
		t.Fatalf("setup: %v", err)
	}

	_, err := ReadData("put remote.txt local.txt")
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want %v", err, fs.ErrNotExist)
	}
}

func TestWriteData(t *testing.T) {
	setupDataDir(t)
	data := []byte("payload from server")

	tests := []struct {
		name     string
		command  func(name string) string // builds the command from the target filename
		setup    func(t *testing.T, path string)
		wantFile bool   // should data/<name> exist afterward?
		wantData []byte // expected contents if it exists
		wantErr  error
	}{
		{
			name:     "get writes new file into data dir",
			command:  func(n string) string { return "get remote.txt " + n },
			wantFile: true,
			wantData: data,
		},
		{
			name:    "get overwrites existing file",
			command: func(n string) string { return "get remote.txt " + n },
			setup: func(t *testing.T, p string) {
				if err := os.WriteFile(p, []byte("old contents that are longer"), 0644); err != nil {
					t.Fatalf("setup: %v", err)
				}
			},
			wantFile: true,
			wantData: data,
		},
		{
			name:     "put does not write",
			command:  func(n string) string { return "put remote.txt " + n },
			wantFile: false,
		},
		{
			name:     "get wrong arg count does not write",
			command:  func(n string) string { return "get " + n },
			wantFile: false,
		},
		{
			name:     "get into missing subdirectory errors",
			command:  func(n string) string { return "get remote.txt " + filepath.Join("no_such_dir", n) },
			wantFile: false,
			wantErr:  fs.ErrNotExist,
		},
	}

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Unique filename per case so cases don't interfere
			name := fmt.Sprintf("out_%d.txt", i)
			path := filepath.Join("data", name)
			if tc.setup != nil {
				tc.setup(t, path)
			}

			err := WriteData(data, tc.command(name))

			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
			} else if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}

			// Nothing should ever land in the working dir itself
			if _, statErr := os.Stat(name); !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("file written outside data dir at %s (stat err=%v)", name, statErr)
			}

			got, readErr := os.ReadFile(path)
			if !tc.wantFile {
				if !errors.Is(readErr, fs.ErrNotExist) {
					t.Fatalf("expected no file at %s, got err=%v", path, readErr)
				}
				return
			}
			if readErr != nil {
				t.Fatalf("expected file, read failed: %v", readErr)
			}
			if !bytes.Equal(got, tc.wantData) {
				t.Errorf("file contents = %q, want %q", got, tc.wantData)
			}
		})
	}
}

func TestWriteDataNoDataDir(t *testing.T) {
	t.Chdir(t.TempDir()) // no data/ folder created

	err := WriteData([]byte("x"), "get remote.txt out.txt")
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want %v", err, fs.ErrNotExist)
	}
	if _, statErr := os.Stat("out.txt"); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("file written outside data dir (stat err=%v)", statErr)
	}
}