package protocol

import (
	"errors"
	"strings"
)

// ParseCommand parses a user CLI line like "/join #sec" or free text.
// Returns (kind, arg, text, err). Free text becomes kind=MSG with arg as current channel set by caller.
func ParseCommand(line string) (cmd string, args []string, text string, err error) {
	line = strings.TrimSpace(line)
	if line == "" {
		return "", nil, "", errors.New("empty")
	}
	if !strings.HasPrefix(line, "/") {
		return "msg", nil, line, nil
	}
	parts := strings.SplitN(line, " ", 3)
	cmd = strings.TrimPrefix(parts[0], "/")
	if len(parts) > 1 {
		args = strings.Fields(parts[1])
	}
	if len(parts) > 2 {
		text = parts[2]
	}
	return cmd, args, text, nil
}

// ValidChannel checks channel naming.
func ValidChannel(c string) bool {
	if len(c) < 2 || len(c) > 64 {
		return false
	}
	if c[0] != '#' && c[0] != '@' {
		return false
	}
	for _, r := range c[1:] {
		if r == ' ' || r == '\n' || r == '\t' {
			return false
		}
	}
	return true
}
