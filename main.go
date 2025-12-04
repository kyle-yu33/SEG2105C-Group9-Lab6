package main

import (
	"fmt"
	"io"
	"net/http"
	"sync"
)

type FetchResult struct {
	URL        string
	StatusCode int
	Size       int
	Error      error
}

func worker(id int, jobs <-chan string, results chan<- FetchResult, wg *sync.WaitGroup) {
	defer wg.Done()

	for url := range jobs {
		fmt.Printf("Worker %d fetching %s\n", id, url)

		resp, err := http.Get(url)
		if err != nil {
			results <- FetchResult{URL: url, Error: err}
			continue
		}

		body, err := io.ReadAll(resp.Body)
		if err != nil {
			results <- FetchResult{URL: url, Error: err}
			//	resp.Body.Close()
			continue
		}

		results <- FetchResult{
			URL:        url,
			StatusCode: resp.StatusCode,
			Size:       len(body),
			Error:      nil,
		}

		resp.Body.Close()
	}
	// TODO: fetch the URL
	// TODO: send Result struct to results channel
	// hint: use resp, err := http.Get(url)
}

func main() {
	urls := []string{
		"https://example.com",
		"https://golang.org",
		"https://uottawa.ca",
		"https://github.com",
		"https://httpbin.org/get",
	}

	numWorkers := 5

	jobs := make(chan string, len(urls))
	results := make(chan FetchResult, len(urls))

	var wg sync.WaitGroup

	// TODO: Start workers
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go worker(i, jobs, results, &wg)
	}

	// TODO: Send jobs
	for _, url := range urls {
		jobs <- url
	}
	close(jobs)

	wg.Wait()
	close(results)

	// TODO: Collect results
	fmt.Println("\n--- Scrape Results ---")
	for res := range results {
		if res.Error != nil {
			fmt.Printf("%s -> error: %v\n", res.URL, res.Error)
		} else {
			fmt.Printf("%s -> status: %d, size: %d bytes\n",
				res.URL, res.StatusCode, res.Size)
		}
	}

	fmt.Println("\nScraping complete!")
}
