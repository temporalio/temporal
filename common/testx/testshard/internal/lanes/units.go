package lanes

import (
	"errors"
	"fmt"
	"os"
	"strings"
)

// AppendUnit appends one sharding unit to the list file.
func AppendUnit(path, pkg, name string) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o666)
	if err != nil {
		return err
	}
	// Write the whole line at once so concurrent writers do not interleave records.
	_, err = file.WriteString(pkg + "\t" + name + "\n")
	return errors.Join(err, file.Close())
}

// ReadUnits reads tab-separated package paths and test names and deduplicates them.
func ReadUnits(path string) (map[string]map[string]bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	units := make(map[string]map[string]bool)
	lineNumber := 0
	for line := range strings.Lines(string(data)) {
		lineNumber++
		line = strings.TrimSuffix(line, "\n")
		pkg, name, ok := strings.Cut(line, "\t")
		if !ok || strings.TrimSpace(pkg) == "" || strings.TrimSpace(name) == "" || strings.Contains(name, "\t") {
			return nil, fmt.Errorf("%s:%d: expected a package path and test name separated by a tab", path, lineNumber)
		}
		if units[pkg] == nil {
			units[pkg] = make(map[string]bool)
		}
		units[pkg][name] = true
	}
	return units, nil
}
