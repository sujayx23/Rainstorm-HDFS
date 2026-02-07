package main

import (
	"bufio"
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

		fmt.Fprintf(writer, "%s\t%s\n", key, value)
		writer.Flush()  // CRITICAL for streaming
	}
}