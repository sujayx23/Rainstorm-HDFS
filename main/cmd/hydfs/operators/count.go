package main

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
)

func main() {
	colIdx := 0
	if len(os.Args) >= 2 {
		colIdx, _ = strconv.Atoi(os.Args[1])
		colIdx-- // 1-indexed to 0-indexed
	}

	counts := make(map[string]int64)

	scanner := bufio.NewScanner(os.Stdin)
	writer := bufio.NewWriter(os.Stdout)

	for scanner.Scan() {
		line := scanner.Text()
		
		// Check for state initialization line
		if strings.HasPrefix(line, "__STATE__:") {
			stateJSON := strings.TrimPrefix(line, "__STATE__:")
			json.Unmarshal([]byte(stateJSON), &counts)
			fmt.Fprintln(writer, "__STATE_ACK__")
			writer.Flush()
			continue
		}
		
		parts := strings.SplitN(line, "\t", 2)

		var value string
		if len(parts) == 2 {
			value = parts[1]
		} else {
			value = line
		}

		// Skip header row
		if strings.Contains(value, "MUTCD") || strings.Contains(value, "ObjectId") {
			fmt.Fprintln(writer, "")
			writer.Flush()
			continue
		}

		// Parse CSV to extract group key
		var groupKey string
		reader := csv.NewReader(strings.NewReader(value))
		fields, err := reader.Read()
		if err == nil && colIdx >= 0 && colIdx < len(fields) {
			groupKey = strings.TrimSpace(fields[colIdx])
		} else {
			// Fallback: try simple comma split
			simpleFields := strings.Split(value, ",")
			if colIdx >= 0 && colIdx < len(simpleFields) {
				groupKey = strings.TrimSpace(simpleFields[colIdx])
			} else {
				groupKey = "total"
			}
		}

		if groupKey == "" {
			groupKey = "unknown"
		}

		// Increment count
		counts[groupKey]++

		// OUTPUT IMMEDIATELY
		fmt.Fprintf(writer, "%s\t%d\n", groupKey, counts[groupKey])
		writer.Flush()
	}
}