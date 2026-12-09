package ct

// This file provides a self-contained, deterministic fake SharePoint REST
// endpoint and the integration tests that exercise the content type rollup
// against a realistic 3-level site hierarchy. Everything runs locally with
// `go test`, so site coverage, pagination completeness, cancellation recovery
// and the performance budget can all be re-verified without a tenant.
//
// Run the sample:
//   go test ./resources/services/ct/... -run TestRollup        -count=5
//   go test ./resources/services/ct/... -run TestRollupBudget   -count=3 -v
//   go test ./resources/services/ct/... -run TestRollupCancel   -count=5 -race

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudquery/plugin-sdk/v4/schema"
	"github.com/koltyakov/gosip"
	"github.com/koltyakov/gosip/api"
	"github.com/rs/zerolog"
)

const (
	sampleBaseCT  = "0x0100A1B2C3D4E5F6"
	sampleChildCT = sampleBaseCT + "01"
	sampleOtherCT = "0x0100FFFFFFFF"

	rootSitePath = "/sites/root"
	bigListID    = "10000000-0000-0000-0000-000000000000"
	hiddenListID = "30000000-0000-0000-0000-000000000000"
	missListID   = "40000000-0000-0000-0000-000000000000"
)

type fakeAuth struct {
	siteURL string
}

func (a *fakeAuth) GetAuth() (string, int64, error)              { return "", 0, nil }
func (a *fakeAuth) SetAuth(*http.Request, *gosip.SPClient) error { return nil }
func (a *fakeAuth) ParseConfig([]byte) error                     { return nil }
func (a *fakeAuth) ReadConfig(string) error                      { return nil }
func (a *fakeAuth) GetSiteURL() string                           { return a.siteURL }
func (a *fakeAuth) GetStrategy() string                          { return "fake" }

type fakeList struct {
	ID                string
	Title             string
	SitePath          string
	Hidden            bool
	AllowContentTypes bool
	ContentTypes      []string
	Items             []map[string]any
	PageSize          int
	Pages             [][]byte
}

type fakeSite struct {
	Path     string
	Children []string
	Lists    []*fakeList
}

type fakeOptions struct {
	// bigListItems is the number of items on the root "big" list (0 disables it).
	bigListItems int
	// bigPageSize is the server-side page size for the big list. The fake server
	// deliberately returns fewer than `$top` items per page and continues via
	// `odata.nextLink`, mirroring SharePoint server-driven paging.
	bigPageSize int
	// smallPageSize is the page size for the per-site small lists.
	smallPageSize int
	// pageDelay is added before every item page response, to make cancellation
	// observable.
	pageDelay time.Duration
	// cancel and cancelAfterPage trigger cancellation after N large-list pages.
	cancel          context.CancelFunc
	cancelAfterPage int
	cancelAt        *atomic.Int64
	// failure injection
	failSitePath  string
	failListID    string
	failListPage  int
	shuffleFields bool
}

type fakeEnv struct {
	t       *testing.T
	baseURL string
	server  *httptest.Server
	opts    fakeOptions

	sites    map[string]*fakeSite
	rootPath string

	ctFields []map[string]any

	expected map[string]struct{}

	mu          sync.Mutex
	websCalls   map[string]int
	listsCalls  map[string]int
	pageStarts  map[string][]time.Time
	pageCount   map[string]int
	ctReqCount  int
	cancelArmed bool
	cancelOnce  sync.Once
}

func newFakeSharePoint(t *testing.T, opts fakeOptions) *fakeEnv {
	t.Helper()
	if opts.bigPageSize <= 0 {
		opts.bigPageSize = 500
	}
	if opts.smallPageSize <= 0 {
		opts.smallPageSize = 2
	}

	e := &fakeEnv{
		t:          t,
		opts:       opts,
		sites:      map[string]*fakeSite{},
		rootPath:   rootSitePath,
		expected:   map[string]struct{}{},
		websCalls:  map[string]int{},
		listsCalls: map[string]int{},
		pageStarts: map[string][]time.Time{},
		pageCount:  map[string]int{},
	}

	e.buildHierarchy()
	e.buildLists()
	e.buildContentTypeFields()

	e.server = httptest.NewServer(e)
	e.baseURL = e.server.URL
	e.buildPages()

	t.Cleanup(e.server.Close)
	return e
}

func (e *fakeEnv) buildHierarchy() {
	root := &fakeSite{Path: rootSitePath}
	e.sites[strings.ToLower(root.Path)] = root

	parents := []string{root.Path}
	levels := []int{3, 3, 3}
	for level, count := range levels {
		next := make([]string, 0, len(parents)*count)
		for _, parent := range parents {
			for c := 0; c < count; c++ {
				path := fmt.Sprintf("%s/l%d_%s", parent, level+1, string(rune('a'+c)))
				site := &fakeSite{Path: path}
				e.sites[strings.ToLower(path)] = site
				e.sites[strings.ToLower(parent)].Children = append(e.sites[strings.ToLower(parent)].Children, path)
				next = append(next, path)
			}
		}
		parents = next
	}
}

func (e *fakeEnv) buildLists() {
	root := e.sites[strings.ToLower(rootSitePath)]

	if e.opts.bigListItems > 0 {
		big := &fakeList{
			ID:                bigListID,
			Title:             "Big Documents",
			SitePath:          root.Path,
			AllowContentTypes: true,
			ContentTypes:      []string{sampleBaseCT},
			PageSize:          e.opts.bigPageSize,
		}
		for i := 0; i < e.opts.bigListItems; i++ {
			ct := sampleBaseCT
			switch {
			case i%10 == 0:
				ct = sampleOtherCT
			case i%5 == 0:
				ct = sampleChildCT
			}
			item := sampleItem(big.ID, i, ct)
			big.Items = append(big.Items, item)
			if contentTypeIDMatches(ct, sampleBaseCT) {
				e.expected[itemKey(item)] = struct{}{}
			}
		}
		root.Lists = append(root.Lists, big)

		// Non-matching list: must never be pulled.
		root.Lists = append(root.Lists, &fakeList{
			ID:                missListID,
			Title:             "Unrelated",
			SitePath:          root.Path,
			AllowContentTypes: true,
			ContentTypes:      []string{sampleOtherCT},
			PageSize:          e.opts.smallPageSize,
			Items: []map[string]any{
				sampleItem(missListID, 0, sampleOtherCT),
			},
		})
	}

	smallIndex := 0
	sitePaths := make([]string, 0, len(e.sites))
	for path := range e.sites {
		sitePaths = append(sitePaths, path)
	}
	sort.Strings(sitePaths)

	for _, lowerPath := range sitePaths {
		site := e.sites[lowerPath]
		listID := fmt.Sprintf("20000000-0000-0000-0000-%012d", smallIndex)
		smallIndex++

		small := &fakeList{
			ID:                listID,
			Title:             "Small " + site.Path,
			SitePath:          site.Path,
			AllowContentTypes: true,
			ContentTypes:      []string{sampleBaseCT},
			PageSize:          e.opts.smallPageSize,
			Items: []map[string]any{
				sampleItem(listID, 0, sampleBaseCT),
				sampleItem(listID, 1, sampleChildCT),
				sampleItem(listID, 2, sampleOtherCT),
			},
		}
		for _, item := range small.Items {
			if contentTypeIDMatches(item["ContentTypeId"].(string), sampleBaseCT) {
				e.expected[itemKey(item)] = struct{}{}
			}
		}
		site.Lists = append(site.Lists, small)
	}

	// A hidden list that carries the content type must be skipped by the in-memory
	// re-check even if the server returns it despite the `$filter`.
	deep := e.sites[strings.ToLower(fmt.Sprintf("%s/l1_a/l2_a", rootSitePath))]
	deep.Lists = append(deep.Lists, &fakeList{
		ID:                hiddenListID,
		Title:             "Hidden",
		SitePath:          deep.Path,
		AllowContentTypes: true,
		Hidden:            true,
		ContentTypes:      []string{sampleBaseCT},
		PageSize:          e.opts.smallPageSize,
		Items: []map[string]any{
			sampleItem(hiddenListID, 0, sampleBaseCT),
		},
	})
}

func (e *fakeEnv) buildContentTypeFields() {
	e.ctFields = []map[string]any{
		fieldMeta("881f7c1b-2a1e-4f4a-9b2e-1c3d5e7f9a0b", "Title", "Title", "Text"),
		fieldMeta("c1a2b3c4-d5e6-4f70-8192-a3b4c5d6e7f8", "Amount", "Amount", "Number"),
		fieldMeta("d1a2b3c4-d5e6-4f70-8192-a3b4c5d6e7f9", "LaunchDate", "Launch Date", "DateTime"),
		fieldMeta("e1a2b3c4-d5e6-4f70-8192-a3b4c5d6e7fa", "UniqueId", "Unique Id", "Guid"),
		fieldMeta("f1a2b3c4-d5e6-4f70-8192-a3b4c5d6e7fb", "Created", "Created", "DateTime"),
		fieldMeta("02a3b4c5-d6e7-4f81-92a3-b4c5d6e7f8a0", "Modified", "Modified", "DateTime"),
		fieldMeta("13a4b5c6-d7e8-4f92-a3b4-c5d6e7f8a9b1", "ID", "ID", "Counter"),
		fieldMeta("24a5b6c7-d8e9-4fa3-b4c5-d6e7f8a9b0c2", "Author", "Author", "User"),
		fieldMeta("35a6b7c8-d9e0-4fb4-c5d6-e7f8a9b0c1d3", "Editor", "Editor", "User"),
	}
}

func fieldMeta(id, internalName, title, typeAsString string) map[string]any {
	return map[string]any{
		"Id":                 id,
		"InternalName":       internalName,
		"Title":              title,
		"EntityPropertyName": internalName,
		"TypeAsString":       typeAsString,
		"Description":        title,
	}
}

func sampleItem(listID string, idx int, ct string) map[string]any {
	return map[string]any{
		"ID":            idx + 1,
		"UniqueId":      fmt.Sprintf("%s-%06d", listID, idx),
		"Title":         fmt.Sprintf("%s item %d", listID, idx),
		"ContentTypeId": ct,
	}
}

func (e *fakeEnv) buildPages() {
	for _, site := range e.sites {
		for _, list := range site.Lists {
			e.buildPagesFor(list)
		}
	}
}

func (e *fakeEnv) buildPagesFor(list *fakeList) {
	pageSize := list.PageSize
	if pageSize <= 0 || pageSize > len(list.Items) {
		pageSize = len(list.Items)
	}
	if pageSize <= 0 {
		list.Pages = [][]byte{mustJSON(map[string]any{"value": []map[string]any{}})}
		return
	}
	for offset := 0; offset < len(list.Items); offset += pageSize {
		end := offset + pageSize
		if end > len(list.Items) {
			end = len(list.Items)
		}
		page := map[string]any{"value": list.Items[offset:end]}
		if end < len(list.Items) {
			next := fmt.Sprintf("%s%s/_api/Web/Lists('%s')/Items?%s",
				e.baseURL, list.SitePath, list.ID,
				queryEncode(map[string]string{"$skiptoken": strconv.Itoa(end)}),
			)
			page["odata.nextLink"] = next
		}
		list.Pages = append(list.Pages, mustJSON(page))
	}
}

func (e *fakeEnv) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	lower := strings.ToLower(r.URL.Path)
	apiIdx := strings.Index(lower, "/_api/web")
	if apiIdx < 0 {
		http.NotFound(w, r)
		return
	}
	sitePath := strings.ToLower(r.URL.Path[:apiIdx])
	rest := lower[apiIdx+len("/_api/web"):]

	switch {
	case rest == "/webs":
		e.handleWebs(w, r, sitePath)
	case rest == "/lists":
		e.handleLists(w, r, sitePath)
	case rest == "/contenttypes":
		e.handleContentTypes(w, r)
	case strings.HasPrefix(rest, "/lists(") && strings.HasSuffix(rest, "/items"):
		e.handleItems(w, r, sitePath)
	default:
		http.NotFound(w, r)
	}
}

func (e *fakeEnv) handleWebs(w http.ResponseWriter, r *http.Request, sitePath string) {
	e.mu.Lock()
	e.websCalls[sitePath]++
	e.mu.Unlock()

	site, ok := e.sites[sitePath]
	if !ok {
		http.NotFound(w, r)
		return
	}
	values := make([]map[string]any, 0, len(site.Children))
	for _, child := range site.Children {
		values = append(values, map[string]any{"Url": e.baseURL + child})
	}
	writeJSON(w, map[string]any{"value": values})
}

func (e *fakeEnv) handleLists(w http.ResponseWriter, r *http.Request, sitePath string) {
	e.mu.Lock()
	e.listsCalls[sitePath]++
	e.mu.Unlock()

	if e.opts.failSitePath != "" && strings.EqualFold(sitePath, e.opts.failSitePath) {
		writeError(w, "simulated list read failure")
		return
	}

	site, ok := e.sites[sitePath]
	if !ok {
		http.NotFound(w, r)
		return
	}
	values := make([]map[string]any, 0, len(site.Lists))
	for _, list := range site.Lists {
		cts := make([]map[string]any, 0, len(list.ContentTypes))
		for _, ct := range list.ContentTypes {
			cts = append(cts, map[string]any{"StringId": ct})
		}
		values = append(values, map[string]any{
			"Id":                list.ID,
			"Title":             list.Title,
			"AllowContentTypes": list.AllowContentTypes,
			"Hidden":            list.Hidden,
			"ContentTypes":      cts,
		})
	}
	writeJSON(w, map[string]any{"value": values})
}

func (e *fakeEnv) handleContentTypes(w http.ResponseWriter, r *http.Request) {
	e.mu.Lock()
	e.ctReqCount++
	n := e.ctReqCount
	fields := e.ctFields
	if e.opts.shuffleFields && len(fields) > 1 {
		rotated := make([]map[string]any, 0, len(fields))
		shift := n % len(fields)
		rotated = append(rotated, fields[shift:]...)
		rotated = append(rotated, fields[:shift]...)
		fields = rotated
	}
	e.mu.Unlock()

	writeJSON(w, map[string]any{"value": []map[string]any{{
		"StringId":    sampleBaseCT,
		"Name":        "Sample Document",
		"Description": "Sample content type used by the local rollup sample",
		"Fields":      fields,
	}}})
}

func (e *fakeEnv) handleItems(w http.ResponseWriter, r *http.Request, sitePath string) {
	listID := extractListID(r.URL.Path)
	list := e.findList(sitePath, listID)
	if list == nil {
		http.NotFound(w, r)
		return
	}

	offset := 0
	if token := r.URL.Query().Get("$skiptoken"); token != "" {
		offset, _ = strconv.Atoi(token)
	}
	pageSize := list.PageSize
	if pageSize <= 0 {
		pageSize = len(list.Items)
	}
	pageIndex := 0
	if pageSize > 0 {
		pageIndex = offset / pageSize
	}

	started := time.Now()
	e.mu.Lock()
	e.pageStarts[listID] = append(e.pageStarts[listID], started)
	e.pageCount[listID]++
	armed := e.cancelArmed
	e.mu.Unlock()

	if e.opts.failListID != "" && strings.EqualFold(listID, e.opts.failListID) && pageIndex == e.opts.failListPage {
		writeError(w, "simulated item read failure")
		return
	}

	if e.opts.pageDelay > 0 {
		time.Sleep(e.opts.pageDelay)
	}

	if pageIndex >= len(list.Pages) {
		http.Error(w, "page out of range", http.StatusNotFound)
		return
	}

	// When armed, cancellation fires once as soon as the configured page has
	// been served.
	if armed && len(list.Items) >= 1000 && pageIndex >= e.opts.cancelAfterPage {
		e.fireCancel()
	}

	body := list.Pages[pageIndex]
	w.Header().Set("Content-Type", "application/json;odata=nometadata")
	_, _ = w.Write(body)
}

func (e *fakeEnv) fireCancel() {
	e.cancelOnce.Do(func() {
		if e.opts.cancelAt != nil {
			e.opts.cancelAt.Store(time.Now().UnixNano())
		}
		if e.opts.cancel != nil {
			e.opts.cancel()
		}
	})
}

func (e *fakeEnv) findList(sitePath, listID string) *fakeList {
	site, ok := e.sites[sitePath]
	if !ok {
		return nil
	}
	for _, list := range site.Lists {
		if strings.EqualFold(list.ID, listID) {
			return list
		}
	}
	return nil
}

func (e *fakeEnv) Reset() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.websCalls = map[string]int{}
	e.listsCalls = map[string]int{}
	e.pageStarts = map[string][]time.Time{}
	e.pageCount = map[string]int{}
	e.ctReqCount = 0
}

func (e *fakeEnv) armCancel(armed bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cancelArmed = armed
}

func (e *fakeEnv) websCallsFor(path string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.websCalls[strings.ToLower(path)]
}

func (e *fakeEnv) listsCallsFor(path string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.listsCalls[strings.ToLower(path)]
}

func (e *fakeEnv) pageStartsFor(listID string) []time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	res := make([]time.Time, len(e.pageStarts[listID]))
	copy(res, e.pageStarts[listID])
	return res
}

func (e *fakeEnv) pageCountFor(listID string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.pageCount[listID]
}

func (e *fakeEnv) sitePaths() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	paths := make([]string, 0, len(e.sites))
	for path := range e.sites {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	return paths
}

func (e *fakeEnv) expectedKeys() []string {
	keys := make([]string, 0, len(e.expected))
	for key := range e.expected {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func (e *fakeEnv) buildRollup() *ContentTypesRollup {
	client := &gosip.SPClient{AuthCnfg: &fakeAuth{siteURL: e.baseURL + rootSitePath}}
	return NewContentTypesRollup(api.NewSP(client), zerolog.Nop())
}

func runRollup(t *testing.T, ctx context.Context, rollup *ContentTypesRollup, ctID string, spec Spec) ([]map[string]any, error, time.Duration) {
	t.Helper()
	res := make(chan any)
	errCh := make(chan error, 1)
	start := time.Now()

	go func() {
		err := rollup.Resolver(ctID, spec, &schema.Table{Name: "sample_rollup"})(ctx, nil, nil, res)
		close(res)
		errCh <- err
	}()

	items := make([]map[string]any, 0)
	for raw := range res {
		item, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("unexpected resolver payload type %T", raw)
		}
		items = append(items, item)
	}
	err := <-errCh
	return items, err, time.Since(start)
}

func deliveredKeys(items []map[string]any) []string {
	keys := make([]string, 0, len(items))
	for _, item := range items {
		keys = append(keys, itemKey(item))
	}
	sort.Strings(keys)
	return keys
}

func assertSameKeys(t *testing.T, got []map[string]any, want []string) {
	t.Helper()
	gotKeys := deliveredKeys(got)
	if len(gotKeys) != len(want) {
		t.Fatalf("delivered %d items, want %d", len(gotKeys), len(want))
	}
	for i := range want {
		if gotKeys[i] != want[i] {
			t.Fatalf("item mismatch at %d: got %q want %q", i, gotKeys[i], want[i])
		}
	}
}

func TestRollupSiteCoveragePaginationAndPrefix(t *testing.T) {
	env := newFakeSharePoint(t, fakeOptions{bigListItems: 10000, bigPageSize: 500})
	rollup := env.buildRollup()
	spec := Spec{Select: []string{"ID", "Title"}}

	items, err, _ := runRollup(t, context.Background(), rollup, sampleBaseCT, spec)
	if err != nil {
		t.Fatalf("resolver returned error: %v", err)
	}

	// Site coverage: every site in the 3-level hierarchy (root + 3 + 9 + 27)
	// must be visited exactly once for both sub-site discovery and list lookup.
	paths := env.sitePaths()
	if len(paths) != 40 {
		t.Fatalf("sample hierarchy has %d sites, want 40", len(paths))
	}
	for _, path := range paths {
		if got := env.websCallsFor(path); got != 1 {
			t.Fatalf("site %q webs visited %d times, want 1", path, got)
		}
		if got := env.listsCallsFor(path); got != 1 {
			t.Fatalf("site %q lists visited %d times, want 1", path, got)
		}
	}

	// Pagination: the 10,000-item list is served in 500-item pages, so all 20
	// pages must be fetched.
	wantPages := (10000 + 499) / 500
	if got := env.pageCountFor(bigListID); got != wantPages {
		t.Fatalf("big list fetched %d pages, want %d", got, wantPages)
	}

	// Prefix filter: only the base and child content types are delivered.
	assertSameKeys(t, items, env.expectedKeys())
	sawBase, sawChild := false, false
	for _, item := range items {
		ct, _ := item["ContentTypeId"].(string)
		if !contentTypeIDMatches(ct, sampleBaseCT) {
			t.Fatalf("delivered item with non-matching content type %q", ct)
		}
		switch ct {
		case sampleBaseCT:
			sawBase = true
		case sampleChildCT:
			sawChild = true
		}
	}
	if !sawBase || !sawChild {
		t.Fatalf("expected both base (%v) and child (%v) content type items", sawBase, sawChild)
	}

	// Lists that never matched the content type (unrelated / hidden) are never pulled.
	if got := env.pageCountFor(missListID); got != 0 {
		t.Fatalf("non-matching list fetched %d pages, want 0", got)
	}
	if got := env.pageCountFor(hiddenListID); got != 0 {
		t.Fatalf("hidden list fetched %d pages, want 0", got)
	}

	// Repeated run yields the exact same ordered sequence.
	env.Reset()
	items2, err, _ := runRollup(t, context.Background(), rollup, sampleBaseCT, spec)
	if err != nil {
		t.Fatalf("second run returned error: %v", err)
	}
	first := itemKeysInOrder(items)
	second := itemKeysInOrder(items2)
	if len(first) != len(second) {
		t.Fatalf("repeat run delivered %d items, first run %d", len(second), len(first))
	}
	for i := range first {
		if first[i] != second[i] {
			t.Fatalf("repeat run differs at %d: %q vs %q", i, second[i], first[i])
		}
	}
}

func TestRollupBudget(t *testing.T) {
	env := newFakeSharePoint(t, fakeOptions{bigListItems: 10000, bigPageSize: 1000})
	rollup := env.buildRollup()
	spec := Spec{Select: []string{"ID", "Title"}}
	ctID := sampleBaseCT

	const (
		warmup  = 2
		samples = 20
		budget  = 8 * time.Second
	)

	var baseline []string
	for i := 0; i < warmup; i++ {
		items, err, _ := runRollup(t, context.Background(), rollup, ctID, spec)
		if err != nil {
			t.Fatalf("warmup run %d failed: %v", i, err)
		}
		baseline = itemKeysInOrder(items)
	}

	durations := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		env.Reset()
		items, err, dur := runRollup(t, context.Background(), rollup, ctID, spec)
		if err != nil {
			t.Fatalf("sample run %d failed: %v", i, err)
		}
		if got := itemKeysInOrder(items); len(got) != len(baseline) {
			t.Fatalf("sample run %d delivered %d items, want %d", i, len(got), len(baseline))
		}
		durations = append(durations, dur)
	}

	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95Index := int(math.Ceil(float64(len(durations))*0.95)) - 1
	if p95Index < 0 {
		p95Index = 0
	}
	p95 := durations[p95Index]
	t.Logf("full rollup duration samples: %s", durations)
	t.Logf("P95 duration: %s (budget %s)", p95, budget)
	if p95 > budget {
		t.Fatalf("P95 duration %s exceeds budget %s", p95, budget)
	}
}

func TestRollupCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var cancelAt atomic.Int64

	// Each large-list page takes 20ms to serve, and the cancellation triggers
	// after page 3 of 10. An implementation that ignored the context would keep
	// paging for ~140ms longer and fail the 500ms stop bound on top of its own
	// completion, while a correct implementation stops after at most the one
	// in-flight follow-up page.
	opts := fakeOptions{
		bigListItems:    10000,
		bigPageSize:     1000,
		smallPageSize:   2,
		pageDelay:       20 * time.Millisecond,
		cancel:          cancel,
		cancelAfterPage: 3,
		cancelAt:        &cancelAt,
	}
	env := newFakeSharePoint(t, opts)
	env.armCancel(true)
	rollup := env.buildRollup()
	spec := Spec{Select: []string{"ID", "Title"}}

	items, err, dur := runRollup(t, ctx, rollup, sampleBaseCT, spec)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled resolver returned %v, want context.Canceled", err)
	}

	cancelled := time.Unix(0, cancelAt.Load())
	if cancelled.IsZero() {
		t.Fatalf("cancellation trigger never fired")
	}
	end := time.Now()

	// The resolver must stop pulling new pages and return promptly.
	if stop := end.Sub(cancelled); stop > 500*time.Millisecond {
		t.Fatalf("resolver took %s to stop after cancellation, want <= 500ms", stop)
	}
	// The cancellation fires while serving page index cancelAfterPage; at most
	// one further page (the already in-flight follow-up) may be requested, and
	// none may start more than 500ms after the signal.
	if got := env.pageCountFor(bigListID); got > opts.cancelAfterPage+2 {
		t.Fatalf("fetched %d big-list pages after a cancellation at page %d; paging did not stop", got, opts.cancelAfterPage)
	}
	deadline := cancelled.Add(500 * time.Millisecond)
	for listID, starts := range map[string][]time.Time{bigListID: env.pageStartsFor(bigListID)} {
		for _, started := range starts {
			if started.After(deadline) {
				t.Fatalf("list %q page requested %s after cancellation", listID, started.Sub(cancelled))
			}
		}
	}

	// A list cancelled mid-paging contributes nothing: the partial batch is
	// discarded rather than reported as success.
	if len(items) != 0 {
		t.Fatalf("cancelled run delivered %d items, want 0 (no partial list)", len(items))
	}

	// Re-running from scratch yields the complete, consistent result set. The
	// cancel trigger is disabled and a fresh background context is used, so the
	// rerun is not affected by the earlier cancellation.
	env.armCancel(false)
	env.Reset()
	full, err, _ := runRollup(t, context.Background(), rollup, sampleBaseCT, spec)
	if err != nil {
		t.Fatalf("rerun after cancellation failed: %v", err)
	}
	assertSameKeys(t, full, env.expectedKeys())

	if got := env.pageCountFor(bigListID); got != (10000+999)/1000 {
		t.Fatalf("rerun fetched %d big-list pages, want %d", got, (10000+999)/1000)
	}
	_ = dur
}

func TestRollupFailureLocality(t *testing.T) {
	// Failure while reading a list on a deep sub site must be reported with the
	// site and the list, not swallowed or reported as a partial success.
	deepSite := fmt.Sprintf("%s/l1_a/l2_a/l3_a", rootSitePath)
	listID := "20000000-0000-0000-0000-000000000003"

	env := newFakeSharePoint(t, fakeOptions{
		bigListItems:  100,
		bigPageSize:   50,
		failListID:    listID,
		failListPage:  1,
		smallPageSize: 2,
	})
	rollup := env.buildRollup()
	spec := Spec{Select: []string{"ID", "Title"}}

	items, err, _ := runRollup(t, context.Background(), rollup, sampleBaseCT, spec)
	if err == nil {
		t.Fatalf("expected a read failure to surface as an error")
	}
	if !strings.Contains(err.Error(), deepSite) {
		t.Fatalf("error does not locate the site: %v", err)
	}
	if !strings.Contains(err.Error(), listID) {
		t.Fatalf("error does not locate the list: %v", err)
	}
	// The failing list's items must not be half-delivered.
	for _, item := range items {
		if strings.HasPrefix(itemKey(item), listID) {
			t.Fatalf("item from failing list was delivered: %s", itemKey(item))
		}
	}

	// Failure while reading sub sites must locate the site as well.
	sitePath := fmt.Sprintf("%s/l1_a/l2_a", rootSitePath)
	env2 := newFakeSharePoint(t, fakeOptions{
		bigListItems:  100,
		failSitePath:  sitePath,
		smallPageSize: 2,
	})
	rollup2 := env2.buildRollup()
	_, err, _ = runRollup(t, context.Background(), rollup2, sampleBaseCT, spec)
	if err == nil {
		t.Fatalf("expected a sub-site read failure to surface as an error")
	}
	if !strings.Contains(err.Error(), sitePath) {
		t.Fatalf("error does not locate the failing site: %v", err)
	}
}

func TestRollupTableColumnsDeterministic(t *testing.T) {
	env := newFakeSharePoint(t, fakeOptions{bigListItems: 10, shuffleFields: true})
	rollup := env.buildRollup()

	spec := Spec{Select: []string{"Title", "Amount", "LaunchDate"}}
	spec.SetDefault()

	first, err := rollup.GetDestTable(sampleBaseCT, spec)
	if err != nil {
		t.Fatalf("first GetDestTable failed: %v", err)
	}
	second, err := rollup.GetDestTable(sampleBaseCT, spec)
	if err != nil {
		t.Fatalf("second GetDestTable failed: %v", err)
	}

	if first.Name != second.Name {
		t.Fatalf("table name differs: %q vs %q", first.Name, second.Name)
	}
	if len(first.Columns) != len(second.Columns) {
		t.Fatalf("column count differs: %d vs %d", len(first.Columns), len(second.Columns))
	}
	if len(first.Columns) != len(spec.Select) {
		t.Fatalf("built %d columns, want one per configured field (%d)", len(first.Columns), len(spec.Select))
	}
	for i := range first.Columns {
		a, b := first.Columns[i], second.Columns[i]
		if a.Name != b.Name {
			t.Fatalf("column %d name differs: %q vs %q", i, a.Name, b.Name)
		}
		if a.Type.String() != b.Type.String() {
			t.Fatalf("column %d type differs: %s vs %s", i, a.Type, b.Type)
		}
		if a.PrimaryKey != b.PrimaryKey {
			t.Fatalf("column %d primary key differs", i)
		}
		if a.Description != spec.Select[i] {
			t.Fatalf("column %d description %q does not follow configured order %q", i, a.Description, spec.Select[i])
		}
	}
}

func itemKeysInOrder(items []map[string]any) []string {
	keys := make([]string, 0, len(items))
	for _, item := range items {
		keys = append(keys, itemKey(item))
	}
	return keys
}

func extractListID(path string) string {
	lower := strings.ToLower(path)
	start := strings.Index(lower, "/lists(")
	if start < 0 {
		return ""
	}
	start += len("/lists(")
	rest := path[start:]
	end := strings.Index(rest, ")")
	if end < 0 {
		return ""
	}
	return strings.Trim(rest[:end], "'\"")
}

func queryEncode(values map[string]string) string {
	parts := make([]string, 0, len(values))
	for k, v := range values {
		parts = append(parts, k+"="+v)
	}
	sort.Strings(parts)
	return strings.Join(parts, "&")
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json;odata=nometadata")
	_, _ = w.Write(mustJSON(v))
}

func writeError(w http.ResponseWriter, message string) {
	w.WriteHeader(http.StatusInternalServerError)
	writeJSON(w, map[string]any{"error": message})
}
