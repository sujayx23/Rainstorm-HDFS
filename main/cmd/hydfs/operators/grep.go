package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

func main() {
    if len(os.Args) < 2 {
        os.Exit(1)
    }
    pattern := os.Args[1]
    
    scanner := bufio.NewScanner(os.Stdin)
    writer := bufio.NewWriter(os.Stdout)
    
    for scanner.Scan() {
        line := scanner.Text()
        parts := strings.SplitN(line, "\t", 2)
        
        var key, value string
        if len(parts) == 2 {
            key, value = parts[0], parts[1]
        } else {
            key, value = line, line
        }
        
        if strings.Contains(value, pattern) {
            fmt.Fprintf(writer, "%s\t%s\n", key, value)
        } else {
            fmt.Fprintln(writer, "")  // CRITICAL: Empty line = filtered out
        }
        writer.Flush()
    }
}