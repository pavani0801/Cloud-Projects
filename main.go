package main

import (
	"bufio"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type Source struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type Article struct {
	Query       string `json:"query"`
	Title       string `json:"title"`
	Description string `json:"description"`
	URL         string `json:"url"`
	PublishedAt string `json:"publishedAt"`
	Source      Source `json:"source"`
	SourceType  string `json:"sourceType"` // "api" or "database" - our internal field
}

type ApiResp struct {
	Status       string    `json:"status"`
	TotalResults int       `json:"totalResults"`
	Articles     []Article `json:"articles"`
}

type QueryInput struct {
	Keyword string
	Days    int
	Results int
}

// fetchRange calls the News API for a keyword in the given date range
func fetchRange(query, apiKey string, from, to time.Time) ([]Article, error) {
	base := "https://newsapi.org/v2/everything"
	v := url.Values{}
	v.Set("q", query)
	v.Set("from", from.Format(time.RFC3339))

	u := base + "?" + v.Encode() + "&apiKey=" + url.QueryEscape(apiKey)
	fmt.Println("DEBUG: URL ->", u)

	resp, err := http.Get(u)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("api returned status %d", resp.StatusCode)
	}

	var r ApiResp
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return nil, err
	}
	if r.Status != "ok" {
		return nil, fmt.Errorf("api status: %s", r.Status)
	}

	// add extra fields before returning
	for i := range r.Articles {
		r.Articles[i].Query = query
		r.Articles[i].SourceType = "api"
	}
	return r.Articles, nil
}

// saveArticles inserts or updates articles in the DB
func saveArticles(db *sql.DB, articles []Article) error {
	for _, a := range articles {
		day := a.PublishedAt[:10]
		_, err := db.Exec(`
			INSERT INTO articles (query, title, description, url, publishedAt, date)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(query, url) DO UPDATE SET
				title = excluded.title,
				description = excluded.description,
				publishedAt = excluded.publishedAt,
				date = excluded.date`,
			a.Query, a.Title, a.Description, a.URL, a.PublishedAt, day)
		if err != nil {
			return err
		}
	}
	return nil
}

// getArticlesFromDB pulls cached articles for a keyword within a date range
func getArticlesFromDB(db *sql.DB, query string, from, to time.Time, limit int) ([]Article, error) {
	rows, err := db.Query(`
		SELECT query, title, description, url, publishedAt
		FROM articles
		WHERE query = ?
		  AND date BETWEEN ? AND ?
		ORDER BY publishedAt DESC
		LIMIT ?`,
		query, from.Format("2006-01-02"), to.Format("2006-01-02"), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var results []Article
	for rows.Next() {
		var a Article
		if err := rows.Scan(&a.Query, &a.Title, &a.Description, &a.URL, &a.PublishedAt); err != nil {
			return nil, err
		}
		a.SourceType = "database"
		results = append(results, a)
	}
	return results, nil
}

func main() {
	fmt.Println("Starting News API Fetcher...")
	fmt.Println("Test output - if you see this, the program is running")

	apiKey := os.Getenv("NEWSAPI_KEY")
	if apiKey == "" {
		fmt.Println("NEWSAPI_KEY environment variable is not set")
		return
	}
	fmt.Println("API Key found")

	// Initialize DB connection
	db, err := sql.Open("sqlite3", "./data/news.db")
	if err != nil {
		log.Fatal("Error opening database:", err)
	}
	defer db.Close()

	// Create mutex for database operations
	var dbMutex sync.Mutex

	// track queries currently in progress
	processingQueries := make(map[string]bool)
	var processingMutex sync.Mutex

	// create table if it doesn’t exist
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS articles (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		query TEXT,
		title TEXT,
		description TEXT,
		url TEXT,
		publishedAt TEXT,
		date TEXT,
		UNIQUE(query, url) ON CONFLICT IGNORE
	)`)
	if err != nil {
		log.Fatal("Error creating table:", err)
	}

	// load queries from input.txt
	fmt.Println("Reading input file...")
	file, err := os.Open("input.txt")
	if err != nil {
		log.Fatal("Error opening input file:", err)
	}
	defer file.Close()

	var queries []QueryInput
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			continue // Skip empty lines
		}
		var q string
		var d, n int
		_, err := fmt.Sscanf(line, "%s %d %d", &q, &d, &n)
		if err != nil {
			fmt.Printf("Skipping invalid line: '%s' (error: %v)\n", line, err)
			continue
		}
		// Convert keyword to lowercase for case-insensitive processing
		q = strings.ToLower(q)
		queries = append(queries, QueryInput{q, d, n})
		fmt.Printf("Parsed query: %s %d %d\n", q, d, n)
	}
	if err := scanner.Err(); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Total queries to process: %d\n", len(queries))

	type result struct {
		articles []Article
		err      error
	}
	ch := make(chan result)
	var wg sync.WaitGroup

	// process each query in a goroutine
	for _, qi := range queries {
		wg.Add(1)
		go func(qi QueryInput) {
			defer wg.Done()
			var finalArticles []Article
			now := time.Now()

			// Determine date range for all requested days
			from := now.Add(-time.Duration(qi.Days) * 24 * time.Hour)
			to := now

			fmt.Printf("\nProcessing query: '%s' for %d days, max %d results\n", qi.Keyword, qi.Days, qi.Results)

			// Check if this query is already being processed by another goroutine
			processingMutex.Lock()
			if processingQueries[qi.Keyword] {
				processingMutex.Unlock()
				// Wait for the other goroutine to finish, then check database
				for {
					processingMutex.Lock()
					if !processingQueries[qi.Keyword] {
						processingMutex.Unlock()
						break
					}
					processingMutex.Unlock()
					time.Sleep(100 * time.Millisecond) // Wait 100ms before checking again
				}
			} else {
				// Mark this query as being processed
				processingQueries[qi.Keyword] = true
				processingMutex.Unlock()
			}

			// First, get cached articles from DB up to the requested Results
			dbMutex.Lock()
			dbArticles, err := getArticlesFromDB(db, qi.Keyword, from, to, qi.Results)
			dbMutex.Unlock()
			if err != nil {
				fmt.Printf("Error reading from database: %v\n", err)
			}

			fmt.Printf("Found %d articles in database for '%s'\n", len(dbArticles), qi.Keyword)
			finalArticles = append(finalArticles, dbArticles...)

			remaining := qi.Results - len(dbArticles)
			if remaining > 0 {
				fmt.Printf("Fetching %d missing articles from API for '%s'\n", remaining, qi.Keyword)
				apiArticles, err := fetchRange(qi.Keyword, apiKey, from, to)
				if err != nil {
					fmt.Printf("API Error: %v - using cached results if available\n", err)
				} else {
					// Filter out articles we already have in database
					var newArticles []Article
					existingURLs := make(map[string]bool)
					for _, dbArticle := range dbArticles {
						existingURLs[dbArticle.URL] = true
					}

					for _, apiArticle := range apiArticles {
						if !existingURLs[apiArticle.URL] && len(newArticles) < remaining {
							newArticles = append(newArticles, apiArticle)
						}
					}

					fmt.Printf("Found %d new articles from API for '%s'\n", len(newArticles), qi.Keyword)
					finalArticles = append(finalArticles, newArticles...)

					// Save only the new articles to database
					if len(newArticles) > 0 {
						dbMutex.Lock()
						saveArticles(db, newArticles)
						dbMutex.Unlock()
						fmt.Printf("Saved %d new articles to database\n", len(newArticles))
					}
				}
			} else {
				fmt.Printf("Using only cached results for '%s' (no API call needed)\n", qi.Keyword)
			}

			fmt.Printf("Total results for '%s': %d articles\n", qi.Keyword, len(finalArticles))

			// Mark this query as no longer being processed
			processingMutex.Lock()
			processingQueries[qi.Keyword] = false
			processingMutex.Unlock()

			ch <- result{finalArticles, nil}
		}(qi)
	}

	go func() {
		wg.Wait()
		close(ch)
	}()

	// Process results and create separate output files for each keyword
	keywordResults := make(map[string][]Article)

	for res := range ch {
		if res.err != nil {
			fmt.Println("Error:", res.err)
			continue
		}

		// Group articles by keyword
		for _, article := range res.articles {
			keywordResults[article.Query] = append(keywordResults[article.Query], article)
		}
	}

	// Create separate output file for each keyword
	for keyword, articles := range keywordResults {
		filename := fmt.Sprintf("./data/output_%s.txt", keyword)
		file, err := os.Create(filename)
		if err != nil {
			log.Printf("Error creating file %s: %v", filename, err)
			continue
		}

		// Write articles in plain text format
		for i, article := range articles {
			fmt.Fprintf(file, "=== Article %d ===\n", i+1)
			fmt.Fprintf(file, "Title: %s\n", article.Title)
			fmt.Fprintf(file, "Author: %s\n", article.Source.Name)
			fmt.Fprintf(file, "Description: %s\n", article.Description)
			fmt.Fprintf(file, "URL: %s\n", article.URL)
			fmt.Fprintf(file, "Source: %s\n", article.SourceType)
			fmt.Fprintf(file, "Published: %s\n", article.PublishedAt)
			fmt.Fprintf(file, "\n")
		}

		file.Close()
		fmt.Printf("Created: %s (%d articles)\n", filename, len(articles))
	}

	fmt.Printf("\nResults exported successfully!\n")
	fmt.Printf("Total keywords processed: %d\n", len(keywordResults))

	// Force output to appear
	fmt.Print("Program completed successfully!\n")
	os.Stdout.Sync()
}
