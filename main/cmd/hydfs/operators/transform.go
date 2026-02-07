package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "Usage: transform <old,new> OR transform <old> <new>")
		os.Exit(1)
	}
	
	var oldPattern, newPattern string
	
	if len(os.Args) >= 3 {
		// Two separate args: transform old new
		oldPattern = os.Args[1]
		newPattern = os.Args[2]
	} else {
		// Single arg with comma or space: transform "old,new" or "old new"
		arg := os.Args[1]
		if strings.Contains(arg, ",") {
			parts := strings.SplitN(arg, ",", 2)
			oldPattern, newPattern = parts[0], parts[1]
		} else {
			parts := strings.SplitN(arg, " ", 2)
			if len(parts) == 2 {
				oldPattern, newPattern = parts[0], parts[1]
			} else {
				oldPattern = arg
				newPattern = ""
			}
		}
	}
	
	scanner := bufio.NewScanner(os.Stdin)
	writer := bufio.NewWriter(os.Stdout)
	
	for scanner.Scan() {
		line := scanner.Text()
		parts := strings.SplitN(line, "\t", 2)
		
		// FIX: Always output something - empty line for invalid input
		if len(parts) != 2 {
			fmt.Fprintln(writer, "")  // Empty line = filtered
			writer.Flush()
			continue
		}
		
		value := parts[1]
		newValue := strings.ReplaceAll(value, oldPattern, newPattern)
		
		fmt.Fprintf(writer, "%s\t%s\n", newValue, newValue)
		writer.Flush()
	}
}