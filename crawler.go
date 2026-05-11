package main

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"
)

// Crawler fetches a WordPress site and saves it as static files.
type Crawler struct {
	base    *url.URL // scheme + host of the target site
	outDir  string
	workers int
	formURL string // optional contact form handler URL

	mu               sync.Mutex
	visited          map[string]bool   // keyed by URL
	saved            map[string]bool   // keyed by output file path (prevents double-writes)
	externalRedirects map[string]string // root-relative path → absolute external URL
	queue            chan string
	wg               sync.WaitGroup

	client *http.Client
}

func NewCrawler(baseURL, outDir string, workers int, formURL string) (*Crawler, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("parsing URL: %w", err)
	}
	if u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("URL must include scheme and host (e.g. https://example.com)")
	}

	// Follow any redirect on the root URL so that e.g. example.com → www.example.com
	// is handled automatically. We use a no-redirect client just to detect the Location.
	probeClient := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	if resp, err := probeClient.Get(u.String()); err == nil {
		resp.Body.Close()
		if loc := resp.Header.Get("Location"); loc != "" {
			if dest, err := url.Parse(loc); err == nil && dest.Host != "" {
				log.Printf("Following redirect: %s → %s", u.Host, dest.Host)
				u = dest
			}
		}
	}

	base := &url.URL{Scheme: u.Scheme, Host: u.Host}
	return &Crawler{
		base:    base,
		outDir:  outDir,
		workers: workers,
		formURL: formURL,
		visited:           make(map[string]bool),
		saved:             make(map[string]bool),
		externalRedirects: make(map[string]string),
		queue:   make(chan string, 10000),
		client: &http.Client{
			Timeout: 30 * time.Second,
		},
	}, nil
}

// skipPaths are URL path prefixes we never crawl (WordPress admin/API/feeds).
var skipPaths = []string{
	"/wp-admin",
	"/wp-login",
	"/wp-json",
	"/feed",
	"/xmlrpc.php",
	"/wp-cron.php",
	"/wp-comments-post.php",
}

func (c *Crawler) shouldSkip(u *url.URL) bool {
	if u.Hostname() != c.base.Hostname() {
		return true
	}
	p := strings.ToLower(u.Path)
	for _, skip := range skipPaths {
		if p == skip || strings.HasPrefix(p, skip+"/") {
			return true
		}
	}
	// Skip any /feed/ segment anywhere in the path (e.g. /post-name/feed/)
	if strings.Contains(p, "/feed/") || strings.HasSuffix(p, "/feed") {
		return true
	}
	// Skip feed query params
	if strings.Contains(u.RawQuery, "feed=") {
		return true
	}
	return false
}

// enqueue adds a URL to the work queue if it hasn't been visited.
// It is safe to call concurrently. Uses a goroutine to avoid blocking
// if the channel buffer is full.
func (c *Crawler) enqueue(rawURL string) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return
	}
	u = c.base.ResolveReference(u)
	u.Fragment = "" // strip anchors

	if c.shouldSkip(u) {
		return
	}

	normalized := u.String()

	c.mu.Lock()
	if c.visited[normalized] {
		c.mu.Unlock()
		return
	}
	c.visited[normalized] = true
	c.wg.Add(1)
	c.mu.Unlock()

	go func() { c.queue <- normalized }()
}

func (c *Crawler) Run() error {
	if err := os.MkdirAll(c.outDir, 0755); err != nil {
		return err
	}

	for i := 0; i < c.workers; i++ {
		go c.worker()
	}

	// Seed with the root page (and a few well-known static files).
	seeds := []string{
		c.base.String() + "/",
		c.base.String() + "/robots.txt",
		c.base.String() + "/sitemap.xml",
		c.base.String() + "/sitemap_index.xml",
	}
	for _, seed := range seeds {
		c.enqueue(seed)
	}

	c.wg.Wait()
	close(c.queue)

	c.fixExternalRedirects()
	return nil
}

// fixExternalRedirects does a post-processing pass over all saved HTML files,
// replacing root-relative links that turned out to be external redirects with
// their absolute target URLs.
func (c *Crawler) fixExternalRedirects() {
	if len(c.externalRedirects) == 0 {
		return
	}
	log.Printf("Fixing %d external redirect(s) in HTML...", len(c.externalRedirects))
	filepath.Walk(c.outDir, func(p string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || !strings.HasSuffix(p, ".html") {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return nil
		}
		content := string(data)
		changed := false
		for rootPath, externalURL := range c.externalRedirects {
			// Match href="/path" and href="/path/" variants
			for _, rel := range []string{rootPath, strings.TrimRight(rootPath, "/") + "/"} {
				old := `href="` + rel + `"`
				new := `href="` + externalURL + `"`
				if strings.Contains(content, old) {
					content = strings.ReplaceAll(content, old, new)
					changed = true
					log.Printf("  %s: %s → %s", p, rel, externalURL)
				}
			}
		}
		if changed {
			os.WriteFile(p, []byte(content), 0644)
		}
		return nil
	})
}

func (c *Crawler) worker() {
	for rawURL := range c.queue {
		c.processURL(rawURL)
		c.wg.Done()
	}
}

func (c *Crawler) processURL(rawURL string) {
	log.Printf("GET %s", rawURL)

	resp, err := c.client.Get(rawURL)
	if err != nil {
		log.Printf("  ERROR: %v", err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return // silently skip 404s (sitemap.xml etc may not exist)
	}
	if resp.StatusCode != http.StatusOK {
		log.Printf("  HTTP %d (skipping)", resp.StatusCode)
		return
	}

	// Use the final URL after any redirects for path mapping.
	finalURL := resp.Request.URL.String()
	finalParsed, _ := url.Parse(finalURL)

	// If we were redirected off-domain, record the mapping so HTML can be
	// patched afterwards and skip saving any external content.
	if finalParsed.Hostname() != c.base.Hostname() {
		origParsed, _ := url.Parse(rawURL)
		c.mu.Lock()
		c.externalRedirects[origParsed.Path] = finalURL
		c.mu.Unlock()
		log.Printf("  → external redirect: %s", finalURL)
		return
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Printf("  read error: %v", err)
		return
	}

	ct := resp.Header.Get("Content-Type")
	mediaType, _, _ := mime.ParseMediaType(ct)

	outPath := c.urlToPath(finalURL)

	switch {
	case strings.HasPrefix(mediaType, "text/html"):
		rewritten, found := c.processHTML(body, finalURL)
		c.saveFile(outPath, rewritten)
		for _, u := range found {
			c.enqueue(u)
		}
	case strings.HasPrefix(mediaType, "text/css"):
		rewritten, found := c.processCSS(body, finalURL)
		c.saveFile(outPath, rewritten)
		for _, u := range found {
			c.enqueue(u)
		}
	default:
		// JS, images, fonts, XML, etc. — save verbatim.
		c.saveFile(outPath, body)
	}
}

// urlToPath maps a URL to a local file path under outDir.
//
//	https://example.com/          → outDir/index.html
//	https://example.com/about/    → outDir/about/index.html
//	https://example.com/about     → outDir/about/index.html
//	https://example.com/style.css → outDir/style.css
func (c *Crawler) urlToPath(rawURL string) string {
	u, _ := url.Parse(rawURL)
	p := u.Path

	if p == "" || p == "/" {
		return filepath.Join(c.outDir, "index.html")
	}
	if strings.HasSuffix(p, "/") {
		return filepath.Join(c.outDir, filepath.FromSlash(p), "index.html")
	}
	if path.Ext(p) == "" {
		// Extensionless path — treat as a WordPress page.
		return filepath.Join(c.outDir, filepath.FromSlash(p), "index.html")
	}
	return filepath.Join(c.outDir, filepath.FromSlash(p))
}

func (c *Crawler) saveFile(filePath string, data []byte) {
	// Deduplicate by output path — multiple URLs can resolve to the same file
	// (e.g. "/" and "/?utm_source=x" both map to index.html).
	c.mu.Lock()
	if c.saved[filePath] {
		c.mu.Unlock()
		return
	}
	c.saved[filePath] = true
	c.mu.Unlock()

	if err := os.MkdirAll(filepath.Dir(filePath), 0755); err != nil {
		log.Printf("  mkdir error: %v", err)
		return
	}
	if err := os.WriteFile(filePath, data, 0644); err != nil {
		log.Printf("  write error: %v", err)
		return
	}
	log.Printf("  → %s", filePath)
}

// rewriteURL converts a same-domain absolute URL to root-relative.
// External URLs are returned unchanged.
func (c *Crawler) rewriteURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return raw // already relative or unparseable
	}
	if u.Hostname() != c.base.Hostname() {
		return raw // external — leave as-is
	}
	// Strip scheme + host, keep path + query + fragment.
	result := u.Path
	if u.RawQuery != "" {
		result += "?" + u.RawQuery
	}
	if u.Fragment != "" {
		result += "#" + u.Fragment
	}
	if result == "" {
		result = "/"
	}
	return result
}

// ── HTML processing ──────────────────────────────────────────────────────────

// attrRule describes a URL-bearing attribute on an HTML element.
type attrRule struct {
	attr    string
	enqueue bool // whether to follow the URL (crawl it)
}

var elementAttrs = map[atom.Atom][]attrRule{
	atom.A:      {{"href", true}},
	atom.Link:   {{"href", true}},
	atom.Script: {{"src", true}},
	atom.Img:    {{"src", true}, {"data-src", true}, {"data-lazy-src", true}},
	atom.Source: {{"src", true}},
	atom.Video:  {{"src", true}, {"poster", true}},
	atom.Audio:  {{"src", true}},
	atom.Form:   {{"action", false}},
	atom.Input:  {{"src", true}},
}

func (c *Crawler) processHTML(body []byte, pageURL string) ([]byte, []string) {
	doc, err := html.Parse(bytes.NewReader(body))
	if err != nil {
		return body, nil
	}

	base, _ := url.Parse(pageURL)

	// Check for a <base href> tag that overrides relative URL resolution.
	if bh := findBaseHref(doc); bh != "" {
		if bu, err := url.Parse(bh); err == nil {
			base = base.ResolveReference(bu)
		}
	}

	var found []string
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.ElementNode {
			c.rewriteElement(n, base, &found)
		}
		for ch := n.FirstChild; ch != nil; ch = ch.NextSibling {
			walk(ch)
		}
	}
	walk(doc)

	// Inject contact form shim if the page has a Beaver Builder contact form
	// and a form handler URL was provided.
	if c.formURL != "" && hasContactForm(doc) {
		injectFormShim(doc, c.formURL)
	}

	var buf bytes.Buffer
	if err := html.Render(&buf, doc); err != nil {
		return body, found
	}
	return buf.Bytes(), found
}

// findBaseHref returns the href value of the first <base> element, or "".
func findBaseHref(n *html.Node) string {
	if n.Type == html.ElementNode && n.DataAtom == atom.Base {
		for _, a := range n.Attr {
			if a.Key == "href" {
				return a.Val
			}
		}
	}
	for ch := n.FirstChild; ch != nil; ch = ch.NextSibling {
		if v := findBaseHref(ch); v != "" {
			return v
		}
	}
	return ""
}

func (c *Crawler) rewriteElement(n *html.Node, base *url.URL, found *[]string) {
	rules := elementAttrs[n.DataAtom]

	for i := range n.Attr {
		attr := &n.Attr[i]

		// Named attribute rules (href, src, etc.)
		for _, rule := range rules {
			if attr.Key == rule.attr {
				abs := resolveRef(base, attr.Val)
				if rule.enqueue {
					*found = append(*found, abs)
				}
				attr.Val = c.rewriteURL(abs)
				break
			}
		}

		// srcset — comma-separated "url descriptor" pairs
		if attr.Key == "srcset" {
			for _, u := range parseSrcset(attr.Val) {
				*found = append(*found, resolveRef(base, u))
			}
			attr.Val = c.rewriteSrcset(attr.Val, base)
		}

		// Inline styles
		if attr.Key == "style" {
			attr.Val = c.rewriteCSSText(attr.Val, base)
		}

		// <meta content="..."> when it holds an image/URL (og:image, twitter:image, etc.)
		if n.DataAtom == atom.Meta && attr.Key == "content" {
			if u, err := url.Parse(attr.Val); err == nil && u.Host == c.base.Host {
				abs := resolveRef(base, attr.Val)
				*found = append(*found, abs)
				attr.Val = c.rewriteURL(abs)
			}
		}
	}

	// Rewrite URLs inside <style> blocks
	if n.DataAtom == atom.Style && n.FirstChild != nil && n.FirstChild.Type == html.TextNode {
		rewritten, urls := c.processCSS([]byte(n.FirstChild.Data), base.String())
		n.FirstChild.Data = string(rewritten)
		*found = append(*found, urls...)
	}
}

// ── CSS processing ───────────────────────────────────────────────────────────

var (
	// Three patterns: double-quoted, single-quoted, unquoted
	cssURLRe = regexp.MustCompile(
		`url\(\s*"([^"]+)"\s*\)` +
			`|url\(\s*'([^']+)'\s*\)` +
			`|url\(\s*([^'"\)\s][^\)\s]*)\s*\)`,
	)
	cssImportRe = regexp.MustCompile(
		`@import\s+"([^"]+)"` +
			`|@import\s+'([^']+)'`,
	)
)

// cssURLValue extracts the URL string and quote character from a url(...) match.
// Returns ("", "") if nothing useful is found.
func cssURLValue(sub []string) (val, quote string) {
	// sub[1]=double-quoted, sub[2]=single-quoted, sub[3]=unquoted
	switch {
	case len(sub) > 1 && sub[1] != "":
		return sub[1], `"`
	case len(sub) > 2 && sub[2] != "":
		return sub[2], `'`
	case len(sub) > 3 && sub[3] != "":
		return sub[3], ""
	}
	return "", ""
}

// cssImportValue extracts the URL from an @import match.
func cssImportValue(sub []string) (val, quote string) {
	switch {
	case len(sub) > 1 && sub[1] != "":
		return sub[1], `"`
	case len(sub) > 2 && sub[2] != "":
		return sub[2], `'`
	}
	return "", ""
}

func (c *Crawler) processCSS(body []byte, cssURL string) ([]byte, []string) {
	base, _ := url.Parse(cssURL)
	text := string(body)
	var found []string

	// Rewrite url(...) references
	text = cssURLRe.ReplaceAllStringFunc(text, func(match string) string {
		sub := cssURLRe.FindStringSubmatch(match)
		val, q := cssURLValue(sub)
		if val == "" || strings.HasPrefix(val, "data:") {
			return match
		}
		abs := resolveRef(base, val)
		found = append(found, abs)
		return "url(" + q + c.rewriteURL(abs) + q + ")"
	})

	// Rewrite @import "..." references
	text = cssImportRe.ReplaceAllStringFunc(text, func(match string) string {
		sub := cssImportRe.FindStringSubmatch(match)
		val, q := cssImportValue(sub)
		if val == "" {
			return match
		}
		abs := resolveRef(base, val)
		found = append(found, abs)
		return "@import " + q + c.rewriteURL(abs) + q
	})

	return []byte(text), found
}

func (c *Crawler) rewriteCSSText(css string, base *url.URL) string {
	return cssURLRe.ReplaceAllStringFunc(css, func(match string) string {
		sub := cssURLRe.FindStringSubmatch(match)
		val, q := cssURLValue(sub)
		if val == "" || strings.HasPrefix(val, "data:") {
			return match
		}
		abs := resolveRef(base, val)
		return "url(" + q + c.rewriteURL(abs) + q + ")"
	})
}

func (c *Crawler) rewriteSrcset(srcset string, base *url.URL) string {
	parts := strings.Split(srcset, ",")
	for i, part := range parts {
		part = strings.TrimSpace(part)
		fields := strings.Fields(part)
		if len(fields) == 0 {
			continue
		}
		fields[0] = c.rewriteURL(resolveRef(base, fields[0]))
		parts[i] = " " + strings.Join(fields, " ")
	}
	return strings.Join(parts, ",")
}

func parseSrcset(srcset string) []string {
	var urls []string
	for _, part := range strings.Split(srcset, ",") {
		if fields := strings.Fields(strings.TrimSpace(part)); len(fields) > 0 {
			urls = append(urls, fields[0])
		}
	}
	return urls
}

// resolveRef resolves ref relative to base, returning an absolute URL string.
func resolveRef(base *url.URL, ref string) string {
	r, err := url.Parse(ref)
	if err != nil {
		return ref
	}
	return base.ResolveReference(r).String()
}

// ── Beaver Builder contact form shim ────────────────────────────────────────

// hasContactForm reports whether the parsed HTML document contains a
// Beaver Builder contact form (class="fl-contact-form").
func hasContactForm(doc *html.Node) bool {
	var found bool
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if found {
			return
		}
		if n.Type == html.ElementNode && n.DataAtom == atom.Form {
			for _, a := range n.Attr {
				if a.Key == "class" && strings.Contains(a.Val, "fl-contact-form") {
					found = true
					return
				}
			}
		}
		for ch := n.FirstChild; ch != nil; ch = ch.NextSibling {
			walk(ch)
		}
	}
	walk(doc)
	return found
}

// injectFormShim appends a <script> to <body> that intercepts the Beaver
// Builder contact form and posts to formURL instead of wp-admin/admin-ajax.php.
func injectFormShim(doc *html.Node, formURL string) {
	script := &html.Node{
		Type:     html.ElementNode,
		DataAtom: atom.Script,
		Data:     "script",
		Attr:     []html.Attribute{{Key: "type", Val: "text/javascript"}},
	}
	js := strings.ReplaceAll(`
(function(){
  var form = document.querySelector('.fl-contact-form');
  if (!form) return;
  var successEl = form.parentNode.querySelector('.fl-success-msg');
  var errorEl   = form.querySelector('.fl-send-error');
  var btn       = form.querySelector('.fl-button');
  if (!btn) return;

  btn.addEventListener('click', function(e) {
    e.preventDefault();
    e.stopPropagation();

    var name    = (form.querySelector('[name="fl-name"]') || {}).value || '';
    var email   = (form.querySelector('[name="fl-email"]') || {}).value || '';
    var phone   = (form.querySelector('[name="fl-phone"]') || {}).value || '';
    var message = (form.querySelector('[name="fl-message"]') || {}).value || '';

    // Show existing BB validation errors by triggering the normal BB submit path
    // only if fields are empty — otherwise we take over.
    if (!name.trim() || !email.trim() || !message.trim()) return;

    var data = new URLSearchParams();
    data.append('name',    name.trim());
    data.append('email',   email.trim());
    data.append('phone',   phone.trim());
    data.append('message', message.trim());

    btn.style.opacity = '0.6';
    btn.style.pointerEvents = 'none';

    fetch('FORM_URL', { method: 'POST', body: data })
      .then(function(r){ return r.json(); })
      .then(function(json){
        if (json.status === 'ok') {
          form.style.display = 'none';
          if (successEl) { successEl.style.display = 'block'; }
        } else {
          if (errorEl) { errorEl.style.display = 'block'; }
          btn.style.opacity = '';
          btn.style.pointerEvents = '';
        }
      })
      .catch(function(){
        if (errorEl) { errorEl.style.display = 'block'; }
        btn.style.opacity = '';
        btn.style.pointerEvents = '';
      });
  });
})();
`, "FORM_URL", formURL)

	script.AppendChild(&html.Node{Type: html.TextNode, Data: js})

	// Append to <body>
	var body *html.Node
	var findBody func(*html.Node)
	findBody = func(n *html.Node) {
		if body != nil {
			return
		}
		if n.Type == html.ElementNode && n.DataAtom == atom.Body {
			body = n
			return
		}
		for ch := n.FirstChild; ch != nil; ch = ch.NextSibling {
			findBody(ch)
		}
	}
	findBody(doc)
	if body != nil {
		body.AppendChild(script)
	}
}
