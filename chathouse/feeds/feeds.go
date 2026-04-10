package feeds

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/mmcdole/gofeed"
)

// Source is a feed URL with tags applied to every emitted item.
type Source struct {
	Name string
	URL  string
	Tags []string
}

// Item is a normalized feed item.
type Item struct {
	Source  string
	Title   string
	URL     string
	Summary string
	Tags    []string
	PubTS   int64
}

// Ingestor polls RSS/Atom feeds and emits Items.
type Ingestor struct {
	sources []Source
	out     chan Item
	mu      sync.Mutex
	seen    map[string]struct{}
	parser  *gofeed.Parser
	period  time.Duration
}

func NewIngestor(period time.Duration, sources ...Source) *Ingestor {
	return &Ingestor{
		sources: sources,
		out:     make(chan Item, 128),
		seen:    make(map[string]struct{}),
		parser:  gofeed.NewParser(),
		period:  period,
	}
}

func (i *Ingestor) Items() <-chan Item { return i.out }

func (i *Ingestor) Run(ctx context.Context) {
	tick := time.NewTicker(i.period)
	defer tick.Stop()
	i.poll(ctx) // immediate
	for {
		select {
		case <-ctx.Done():
			close(i.out)
			return
		case <-tick.C:
			i.poll(ctx)
		}
	}
}

func (i *Ingestor) poll(ctx context.Context) {
	for _, s := range i.sources {
		fctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		feed, err := i.parser.ParseURLWithContext(s.URL, fctx)
		cancel()
		if err != nil {
			log.Printf("feeds: %s: %v", s.Name, err)
			continue
		}
		for _, fi := range feed.Items {
			if fi == nil {
				continue
			}
			key := fi.GUID
			if key == "" {
				key = fi.Link
			}
			if key == "" {
				continue
			}
			i.mu.Lock()
			if _, ok := i.seen[key]; ok {
				i.mu.Unlock()
				continue
			}
			i.seen[key] = struct{}{}
			i.mu.Unlock()

			ts := int64(0)
			if fi.PublishedParsed != nil {
				ts = fi.PublishedParsed.Unix()
			}
			item := Item{
				Source:  s.Name,
				Title:   fi.Title,
				URL:     fi.Link,
				Summary: fi.Description,
				Tags:    s.Tags,
				PubTS:   ts,
			}
			select {
			case i.out <- item:
			default:
				// drop if buffer full
			}
		}
	}
}

// DefaultSources provides a curated starter set (ethical cybersecurity).
func DefaultSources() []Source {
	return []Source{
		{Name: "CISA KEV", URL: "https://www.cisa.gov/cybersecurity-advisories/all.xml", Tags: []string{"cve", "advisory"}},
		{Name: "NVD Recent", URL: "https://nvd.nist.gov/feeds/xml/cve/misc/nvd-rss.xml", Tags: []string{"cve"}},
		{Name: "The Hacker News", URL: "https://feeds.feedburner.com/TheHackersNews", Tags: []string{"news"}},
		{Name: "Krebs", URL: "https://krebsonsecurity.com/feed/", Tags: []string{"news"}},
		{Name: "DEF CON", URL: "https://defcon.org/defconrss.xml", Tags: []string{"conference"}},
	}
}
