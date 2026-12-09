package ct

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/cloudquery/plugin-sdk/v4/schema"
	"github.com/koltyakov/gosip/api"
)

type ResolverClosure = func(ctx context.Context, meta schema.ClientMeta, parent *schema.Resource, res chan<- any) error

// itemsPageSize is the REST `$top` page size for list items. SharePoint caps it
// at the list view threshold (5000); larger lists are continued via
// `odata.nextLink` which is followed until exhausted.
const itemsPageSize = 5000

// listRef identifies a list that carries at least one matching content type.
type listRef struct {
	ID    string
	Title string
}

// Resolver builds the content type rollup for a single destination table.
//
// Delivery is atomic: the whole site hierarchy is read, filtered and
// de-duplicated first and the collected rows are only pushed onto the channel
// once every site and list has been read successfully. As a consequence a run
// that fails or is cancelled part-way delivers nothing, so a subsequent run
// starts "from scratch" without re-delivering rows that a previous cancelled
// run had already emitted. (The destination table additionally carries the
// item's UniqueId as its primary key, which keeps repeated runs idempotent at
// the sink as well.)
func (c *ContentTypesRollup) Resolver(contentTypeID string, spec Spec, table *schema.Table) ResolverClosure {
	return func(ctx context.Context, meta schema.ClientMeta, parent *schema.Resource, res chan<- any) error {
		logger := c.logger.With().Str("table", table.Name).Logger()

		logger.Debug().Msgf("discovering sites for %s", table.Name)

		// A breadth-first traversal over the whole site hierarchy starting at
		// the context site. Every reachable sub site is enqueued exactly once,
		// so a deep hierarchy can never be missed and no sub site is visited
		// twice.
		sites, err := c.discoverSites(ctx, c.sp.ToURL())
		if err != nil {
			return fmt.Errorf("failed to discover sites: %w", err)
		}
		logger.Debug().Strs("sites", sites).Msg("sites discovered")

		collected := make([]map[string]any, 0)

		for _, webURL := range sites {
			if err := contextErr(ctx); err != nil {
				return err
			}

			lists, err := c.getLists(ctx, webURL, contentTypeID)
			if err != nil {
				return fmt.Errorf("site %q: failed to get lists: %w", webURL, err)
			}
			logger.Debug().Str("site", webURL).Strs("lists", listTitles(lists)).Msg("lists with content type")

			for _, list := range lists {
				if err := contextErr(ctx); err != nil {
					return err
				}
				items, err := c.readList(ctx, webURL, list, contentTypeID, spec)
				if err != nil {
					return fmt.Errorf("site %q list %q (%s): %w", webURL, list.Title, list.ID, err)
				}
				collected = append(collected, items...)
			}
		}

		// Only now that the whole aggregation succeeded do we deliver. Rows are
		// already in a deterministic order (site -> list -> item) so repeated
		// runs produce identical output.
		for _, item := range collected {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case res <- item:
			}
		}

		return nil
	}
}

// getWeb returns a Web API client for a site, normalising a trailing slash so
// that <site>/_api/Web is built consistently for the context site and sub sites.
func (c *ContentTypesRollup) getWeb(webURL string) *api.Web {
	return c.sp.Web().FromURL(fmt.Sprintf("%s/_api/Web", strings.TrimRight(webURL, "/")))
}

func (c *ContentTypesRollup) requestConfig(ctx context.Context) *api.RequestConfig {
	return &api.RequestConfig{Context: ctx}
}

// discoverSites returns every site reachable from webURL (including webURL),
// visited at most once in a stable breadth-first order.
func (c *ContentTypesRollup) discoverSites(ctx context.Context, webURL string) ([]string, error) {
	root := strings.TrimRight(strings.TrimSpace(webURL), "/")

	visited := make(map[string]struct{})
	queue := []string{root}
	sites := make([]string, 0)

	for len(queue) > 0 {
		if err := contextErr(ctx); err != nil {
			return nil, err
		}

		current := queue[0]
		queue = queue[1:]

		key := siteKey(current)
		if _, ok := visited[key]; ok {
			continue
		}
		visited[key] = struct{}{}
		sites = append(sites, current)

		children, err := c.getChildSites(ctx, current)
		if err != nil {
			return nil, fmt.Errorf("site %q: failed to get sub sites: %w", current, err)
		}

		// Deterministic child order makes repeated runs visit sites (and
		// therefore deliver rows) in exactly the same order regardless of
		// server ordering.
		sort.Strings(children)
		queue = append(queue, children...)
	}

	return sites, nil
}

// getChildSites returns the direct sub sites of a web. Only the immediate
// children are queried; the caller drives the recursion, which keeps the
// hierarchy traversal linear and duplicate free (the previous implementation
// mixed `$expand=Webs` with recursion and could both skip levels and revisit
// sites).
func (c *ContentTypesRollup) getChildSites(ctx context.Context, webURL string) ([]string, error) {
	web := c.getWeb(webURL).Conf(c.requestConfig(ctx))

	resp, err := web.Webs().Select("Url").Top(5000).Get()
	if err != nil {
		return nil, err
	}

	var webs []struct {
		URL string `json:"Url"`
	}
	if err := json.Unmarshal(resp.Normalized(), &webs); err != nil {
		return nil, fmt.Errorf("failed to parse sub sites: %w", err)
	}

	children := make([]string, 0, len(webs))
	for _, web := range webs {
		if url := strings.TrimRight(strings.TrimSpace(web.URL), "/"); url != "" {
			children = append(children, url)
		}
	}

	return children, nil
}

// getLists returns the lists on a site that expose a content type whose id
// starts with ctID (the base content type therefore includes all of its
// children). A list is returned at most once even when several of its content
// types match.
func (c *ContentTypesRollup) getLists(ctx context.Context, webURL string, ctID string) ([]listRef, error) {
	web := c.getWeb(webURL).Conf(c.requestConfig(ctx))

	resp, err := web.Lists().
		Select("Id,Title,AllowContentTypes,Hidden,ContentTypes/StringId").
		Filter("AllowContentTypes eq true and Hidden eq false").
		Expand("ContentTypes").
		Top(5000).Get()
	if err != nil {
		return nil, err
	}

	var lists []struct {
		ID                string `json:"Id"`
		Title             string `json:"Title"`
		AllowContentTypes bool   `json:"AllowContentTypes"`
		Hidden            bool   `json:"Hidden"`
		ContentTypes      []struct {
			StringId string `json:"StringId"`
		} `json:"ContentTypes"`
	}
	if err := json.Unmarshal(resp.Normalized(), &lists); err != nil {
		return nil, fmt.Errorf("failed to parse lists: %w", err)
	}

	seen := make(map[string]struct{})
	refs := make([]listRef, 0, len(lists))
	for _, list := range lists {
		if list.ID == "" {
			continue
		}
		if _, ok := seen[list.ID]; ok {
			continue
		}
		// Re-check the filter in memory as well: some servers silently ignore
		// parts of an `$filter` and we must not pull items from hidden lists.
		if !list.AllowContentTypes || list.Hidden {
			continue
		}

		for _, ct := range list.ContentTypes {
			if contentTypeIDMatches(ct.StringId, ctID) {
				seen[list.ID] = struct{}{}
				refs = append(refs, listRef{ID: list.ID, Title: list.Title})
				break
			}
		}
	}

	// Stable list order keeps multi-list sites deterministic between runs.
	sort.Slice(refs, func(i, j int) bool { return refs[i].ID < refs[j].ID })

	return refs, nil
}

// readList reads every page of a list, filters items by content type prefix and
// de-duplicates across pages. Nothing is delivered from here: the caller only
// emits rows once the whole rollup has succeeded, so a mid-list read failure
// can never leak a half batch as a successful result.
func (c *ContentTypesRollup) readList(ctx context.Context, webURL string, list listRef, ctID string, spec Spec) ([]map[string]any, error) {
	web := c.getWeb(webURL).Conf(c.requestConfig(ctx))
	listAPI := web.Lists().GetByID(list.ID)

	selectProps := make([]string, 0, len(spec.Select)+2)
	selectProps = append(selectProps, spec.Select...)
	selectProps = appendUnique(selectProps, "ContentTypeId")
	selectProps = appendUnique(selectProps, "UniqueId")

	itemsQuery := listAPI.Items().
		Select(strings.Join(selectProps, ",")).
		Top(itemsPageSize).
		Conf(c.requestConfig(ctx))

	if expand := strings.Join(nonEmptyStrings(spec.Expand), ","); expand != "" {
		itemsQuery = itemsQuery.Expand(expand)
	}

	if err := contextErr(ctx); err != nil {
		return nil, err
	}

	page, err := itemsQuery.GetPaged()
	if err != nil {
		return nil, fmt.Errorf("failed to get items: %w", err)
	}

	buffered := make([]map[string]any, 0)
	seen := make(map[string]struct{})
	pageNumber := 0

	for {
		if err := contextErr(ctx); err != nil {
			return nil, err
		}
		pageNumber++

		var itemList []map[string]any
		if err := json.Unmarshal(page.Items.Normalized(), &itemList); err != nil {
			return nil, fmt.Errorf("failed to parse items page %d: %w", pageNumber, err)
		}

		for _, item := range itemList {
			// Accept items of the base content type and any of its children; the
			// comparison is case-insensitive because the configured id may be
			// written in a different case than the REST payload.
			if !contentTypeIDMatches(mapString(item, "ContentTypeId"), ctID) {
				continue
			}

			key := itemKey(item)
			if _, ok := seen[key]; ok {
				// Defensive: pages of the same list must never repeat a row,
				// even if the server overlaps its page windows.
				continue
			}
			seen[key] = struct{}{}
			buffered = append(buffered, item)
		}

		if !page.HasNextPage() {
			break
		}
		if err := contextErr(ctx); err != nil {
			return nil, err
		}

		page, err = page.GetNextPage()
		if err != nil {
			return nil, fmt.Errorf("failed to get items page %d: %w", pageNumber+1, err)
		}
	}

	// A stable in-list order guarantees repeat runs produce the same sequence.
	sort.SliceStable(buffered, func(i, j int) bool {
		return itemKey(buffered[i]) < itemKey(buffered[j])
	})

	return buffered, nil
}

// contextErr normalises a cancelled context to a non-nil error so callers can
// return before starting new (paged) requests.
func contextErr(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

func siteKey(url string) string {
	return strings.ToLower(strings.TrimRight(strings.TrimSpace(url), "/"))
}

func contentTypeIDMatches(id string, base string) bool {
	if id == "" || base == "" {
		return false
	}
	return strings.HasPrefix(strings.ToLower(id), strings.ToLower(base))
}

func mapString(item map[string]any, prop string) string {
	value, ok := item[prop]
	if !ok || value == nil {
		return ""
	}
	str, _ := value.(string)
	return str
}

func itemKey(item map[string]any) string {
	if key := mapString(item, "UniqueId"); key != "" {
		return key
	}
	if value, ok := item["ID"]; ok && value != nil {
		return fmt.Sprint(value)
	}
	// Last resort: a canonical encoding of the whole item. encoding/json sorts
	// map keys, so this key is stable for identical items.
	raw, _ := json.Marshal(item)
	return string(raw)
}

func appendUnique(values []string, value string) []string {
	for _, v := range values {
		if v == value {
			return values
		}
	}
	return append(values, value)
}

func nonEmptyStrings(values []string) []string {
	res := make([]string, 0, len(values))
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			res = append(res, v)
		}
	}
	return res
}

func listTitles(lists []listRef) []string {
	titles := make([]string, 0, len(lists))
	for _, list := range lists {
		titles = append(titles, list.Title)
	}
	return titles
}
