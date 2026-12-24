package storage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/objstore"
)

var ErrArchiveReadOnly = errors.New("storage: archive is read-only")

type ArchiveOptions struct {
	StoreID string
	Now     func() time.Time
}

func DiscoverArchiveStores(ctx context.Context, store objstore.Store) ([]string, error) {
	if store == nil {
		return nil, errObjStoreNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}
	objs, err := store.List(ctx, "stores/")
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{})
	var ids []string
	for _, obj := range objs {
		rest, ok := strings.CutPrefix(obj.Key, "stores/")
		if !ok {
			continue
		}
		id, ok := strings.CutSuffix(rest, "/catalog/CURRENT")
		if !ok || id == "" || strings.Contains(id, "/") {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids, nil
}

func OpenArchive(ctx context.Context, store objstore.Store, opts ArchiveOptions) (*Engine, error) {
	if store == nil {
		return nil, errObjStoreNotConfigured
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}

	var (
		cat *ArchiveCatalog
		err error
	)
	if opts.StoreID != "" {
		cat, err = OpenArchiveCatalog(ctx, store, opts.StoreID, opts.Now())
	} else {
		cat, err = OpenArchiveCatalog(ctx, store, "", opts.Now())
		if errors.Is(err, ErrArchiveNotFound) {
			ids, listErr := DiscoverArchiveStores(ctx, store)
			if listErr != nil {
				return nil, listErr
			}
			switch len(ids) {
			case 0:
				return nil, ErrArchiveNotFound
			case 1:
				cat, err = OpenArchiveCatalog(ctx, store, ids[0], opts.Now())
			default:
				return nil, fmt.Errorf("storage: multiple archive stores found (%s); specify store ID", strings.Join(ids, ", "))
			}
		}
	}
	if err != nil {
		return nil, err
	}

	var summary *ArchiveSummary
	if cat.Summary != nil {
		summary, err = loadArchiveSummary(ctx, store, cat)
		if err != nil {
			return nil, err
		}
	}

	coldSegments := make([]*ColdSegmentReader, len(cat.Segments))
	for i, seg := range cat.Segments {
		coldSegments[i] = OpenColdSegmentReader(store, cat, seg, opts.Now)
	}

	return &Engine{
		storeID:        cat.StoreID,
		readOnly:       true,
		archiveCatalog: cat,
		archiveSummary: summary,
		opts: Options{
			ObjStore: store,
			Now:      opts.Now,
		},
		coldSegments: coldSegments,
	}, nil
}

func (e *Engine) ArchiveCatalog() *ArchiveCatalog {
	return e.archiveCatalog
}

func (e *Engine) ArchiveSummary() *ArchiveSummary {
	return e.archiveSummary
}

func (e *Engine) ArchiveSummaryData() (SummaryData, bool, error) {
	return e.ArchiveSummaryDataContext(context.Background())
}

func (e *Engine) ArchiveSummaryDataContext(ctx context.Context) (SummaryData, bool, error) {
	if e == nil {
		return SummaryData{}, false, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return SummaryData{}, false, err
		}
	}
	segs, coldSegs, _, _, err := e.acquireReadView()
	if err != nil {
		return SummaryData{}, false, err
	}
	releaseSegments(segs)
	releaseColdSegments(coldSegs)
	if e.archiveSummary == nil {
		return SummaryData{}, false, nil
	}
	return SummaryData{
		WindowStart:    e.archiveSummary.WindowStart,
		WindowEnd:      e.archiveSummary.WindowEnd,
		RelError:       e.archiveSummary.RelError,
		DroppedTraces:  e.archiveSummary.DroppedTraces,
		HasDroppedLogs: e.archiveSummary.HasDroppedLogs,
		Buckets:        e.archiveSummary.Buckets,
	}, true, nil
}
