package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/gosom/scrapemate"
	"github.com/gosom/scrapemate/adapters/writers/csvwriter"
	"github.com/gosom/scrapemate/adapters/writers/jsonwriter"
	"github.com/gosom/scrapemate/scrapemateapp"

	"google-scraper-go/deduper"
	"google-scraper-go/exiter"
	"google-scraper-go/gmaps"
	"google-scraper-go/grid"
)

func main() {
	var (
		concurrency int
		maxDepth    int
		inputFile   string
		resultsFile string
		langCode    string
		debug       bool
		jsonOut     bool
		email       bool
		geo         string
		zoom        int
		proxies     string
		gridBBox    string
		gridCellKm  float64
		exitOnInact time.Duration
	)

	flag.IntVar(&concurrency, "c", max(runtime.NumCPU()/2, 1), "concurrency (default: half of CPU cores)")
	flag.IntVar(&maxDepth, "depth", 10, "maximum scroll depth in search results")
	flag.StringVar(&inputFile, "input", "", "path to input file with queries, one per line (required)")
	flag.StringVar(&resultsFile, "results", "stdout", "path to results file (default: stdout)")
	flag.StringVar(&langCode, "lang", "en", "language code for Google (e.g. 'de')")
	flag.BoolVar(&debug, "debug", false, "open browser window (headful mode)")
	flag.BoolVar(&jsonOut, "json", false, "output JSON instead of CSV")
	flag.BoolVar(&email, "email", false, "extract emails from business websites")
	flag.StringVar(&geo, "geo", "", "geo coordinates for search (e.g. '-31.9523,115.8613')")
	flag.IntVar(&zoom, "zoom", 15, "zoom level 0-21")
	flag.StringVar(&proxies, "proxies", "", "comma-separated proxies (protocol://user:pass@host:port)")
	flag.StringVar(&gridBBox, "grid-bbox", "", "bounding box for grid scraping: 'minLat,minLon,maxLat,maxLon'")
	flag.Float64Var(&gridCellKm, "grid-cell", 1.0, "grid cell size in km (use with -grid-bbox)")
	flag.DurationVar(&exitOnInact, "exit-on-inactivity", 0, "exit after inactivity duration (e.g. '5m')")

	flag.Parse()

	if inputFile == "" {
		fmt.Fprintln(os.Stderr, "error: -input flag is required")
		flag.Usage()
		os.Exit(1)
	}

	if zoom < 0 || zoom > 21 {
		fmt.Fprintln(os.Stderr, "error: zoom must be between 0 and 21")
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Received signal, shutting down...")
		cancel()
	}()

	f, err := os.Open(inputFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error opening input file: %v\n", err)
		os.Exit(1)
	}
	defer f.Close()

	var resultsWriter *os.File
	if resultsFile == "stdout" {
		resultsWriter = os.Stdout
	} else {
		resultsWriter, err = os.Create(resultsFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error creating results file: %v\n", err)
			os.Exit(1)
		}
		defer resultsWriter.Close()
	}

	var writer scrapemate.ResultWriter
	if jsonOut {
		writer = jsonwriter.NewJSONWriter(resultsWriter)
	} else {
		writer = csvwriter.NewCsvWriter(csv.NewWriter(resultsWriter))
	}

	dedup := deduper.New()
	exitMonitor := exiter.New()

	var seedJobs []scrapemate.IJob

	if gridBBox != "" {
		bbox, bboxErr := grid.ParseBoundingBox(gridBBox)
		if bboxErr != nil {
			fmt.Fprintf(os.Stderr, "invalid -grid-bbox: %v\n", bboxErr)
			os.Exit(1)
		}

		cellCount := grid.EstimateCellCount(bbox, gridCellKm)
		fmt.Fprintf(os.Stderr, "grid scraping: ~%d cells (%.2f km each)\n", cellCount, gridCellKm)

		seedJobs, err = createGridSeedJobs(langCode, f, maxDepth, email, bbox, gridCellKm, zoom, dedup, exitMonitor)
	} else {
		seedJobs, err = createSeedJobs(langCode, f, maxDepth, email, geo, zoom, dedup, exitMonitor)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "error creating seed jobs: %v\n", err)
		os.Exit(1)
	}

	if len(seedJobs) == 0 {
		fmt.Fprintln(os.Stderr, "no queries found in input file")
		os.Exit(1)
	}

	exitMonitor.SetSeedCount(len(seedJobs))
	exitMonitor.SetCancelFunc(cancel)

	go exitMonitor.Run(ctx)

	var proxyList []string
	if proxies != "" {
		proxyList = strings.Split(proxies, ",")
	}

	opts := []func(*scrapemateapp.Config) error{
		scrapemateapp.WithConcurrency(concurrency),
		scrapemateapp.WithExitOnInactivity(exitOnInact),
	}

	if len(proxyList) > 0 {
		opts = append(opts, scrapemateapp.WithProxies(proxyList))
	}

	if debug {
		opts = append(opts, scrapemateapp.WithJS(
			scrapemateapp.Headfull(),
			scrapemateapp.DisableImages(),
		))
	} else {
		opts = append(opts, scrapemateapp.WithJS(scrapemateapp.DisableImages()))
	}

	opts = append(opts,
		scrapemateapp.WithPageReuseLimit(2),
		scrapemateapp.WithPageReuseLimit(200),
	)

	matecfg, err := scrapemateapp.NewConfig([]scrapemate.ResultWriter{writer}, opts...)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error creating scrapemate config: %v\n", err)
		os.Exit(1)
	}

	app, err := scrapemateapp.NewScrapeMateApp(matecfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error creating scrapemate app: %v\n", err)
		os.Exit(1)
	}
	defer app.Close()

	if err := app.Start(ctx, seedJobs...); err != nil && err != context.Canceled {
		fmt.Fprintf(os.Stderr, "scraper error: %v\n", err)
		os.Exit(1)
	}

	cancel()
}

func createSeedJobs(
	langCode string,
	r *os.File,
	maxDepth int,
	extractEmail bool,
	geoCoordinates string,
	zoom int,
	dedup deduper.Deduper,
	exitMonitor exiter.Exiter,
) ([]scrapemate.IJob, error) {
	var jobs []scrapemate.IJob

	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		query, id := parseLine(line)
		if query == "" {
			continue
		}

		opts := []gmaps.GmapJobOptions{
			gmaps.WithDeduper(dedup),
			gmaps.WithExitMonitor(exitMonitor),
		}

		jobs = append(jobs, gmaps.NewGmapJob(id, langCode, query, maxDepth, extractEmail, geoCoordinates, zoom, opts...))
	}

	return jobs, scanner.Err()
}

func createGridSeedJobs(
	langCode string,
	r *os.File,
	maxDepth int,
	extractEmail bool,
	bbox grid.BoundingBox,
	cellSizeKm float64,
	zoom int,
	dedup deduper.Deduper,
	exitMonitor exiter.Exiter,
) ([]scrapemate.IJob, error) {
	cells := grid.GenerateCells(bbox, cellSizeKm)
	if len(cells) == 0 {
		return nil, fmt.Errorf("grid produced 0 cells — check bounding box and cell size")
	}

	var queries []struct{ text, id string }

	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		query, id := parseLine(line)
		if query != "" {
			queries = append(queries, struct{ text, id string }{query, id})
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}

	var jobs []scrapemate.IJob

	for _, q := range queries {
		for _, cell := range cells {
			cellID := uuid.New().String()
			if q.id != "" {
				cellID = fmt.Sprintf("%s-%s", q.id, cellID)
			}

			opts := []gmaps.GmapJobOptions{
				gmaps.WithDeduper(dedup),
				gmaps.WithExitMonitor(exitMonitor),
			}

			jobs = append(jobs, gmaps.NewGmapJob(
				cellID,
				langCode,
				q.text,
				maxDepth,
				extractEmail,
				cell.GeoCoordinates(),
				zoom,
				opts...,
			))
		}
	}

	return jobs, nil
}

func parseLine(line string) (query, id string) {
	if before, after, ok := strings.Cut(line, "#!#"); ok {
		return strings.TrimSpace(before), strings.TrimSpace(after)
	}
	return line, ""
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
