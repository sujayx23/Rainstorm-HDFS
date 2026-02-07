package main

import (
	"bufio"
	"encoding/csv"
	"fmt"
	"os"
	"strings"
)

func main() {
	scanner := bufio.NewScanner(os.Stdin)
	writer := bufio.NewWriter(os.Stdout)

	for scanner.Scan() {
		line := scanner.Text()
		parts := strings.SplitN(line, "\t", 2)

		var key, value string
		if len(parts) == 2 {
			key = parts[0]
			value = parts[1]
		} else {
			key = line
			value = line
		}

		// Use proper CSV parser
		reader := csv.NewReader(strings.NewReader(value))
		fields, err := reader.Read()

		var output string
		if err != nil || len(fields) < 3 {
			// Fallback: just take first 3 comma-separated parts
			simpleFields := strings.SplitN(value, ",", 4)
			if len(simpleFields) >= 3 {
				output = strings.Join(simpleFields[:3], ",")
			} else {
				output = value
			}
		} else {
			output = fmt.Sprintf("%s,%s,%s", fields[0], fields[1], fields[2])
		}

		fmt.Fprintf(writer, "%s\t%s\n", key, output)
		writer.Flush()  // CRITICAL for streaming
	}
}