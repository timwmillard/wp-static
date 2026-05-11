package main

import (
	"flag"
	"fmt"
	"log"
	"os"
)

func main() {
	siteURL := flag.String("url", "", "WordPress site URL (e.g. https://example.com)")
	outDir := flag.String("out", "output", "Output directory")
	workers := flag.Int("workers", 5, "Concurrent download workers")
	formURL := flag.String("form-url", "", "Contact form handler URL (e.g. https://api.yourdomain.com/contact)")
	flag.Parse()

	if *siteURL == "" {
		fmt.Fprintln(os.Stderr, "Usage: wp-static -url https://example.com [-out output] [-workers 5] [-form-url https://api.example.com/contact]")
		os.Exit(1)
	}

	c, err := NewCrawler(*siteURL, *outDir, *workers, *formURL)
	if err != nil {
		log.Fatalf("Error: %v", err)
	}

	if *formURL != "" {
		log.Printf("Contact forms → %s", *formURL)
	}
	log.Printf("Crawling %s → %s/", *siteURL, *outDir)
	if err := c.Run(); err != nil {
		log.Fatalf("Crawl failed: %v", err)
	}
	log.Println("Done.")
}
