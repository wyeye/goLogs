package application

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	catalog "github.com/wyeye/goLogs/server/internal/catalog/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// fakeServices is an in-memory catalog.ServiceRepository for unit tests.
type fakeServices struct {
	mu         sync.Mutex
	services   map[int64]catalog.Service
	instances  map[int64][]catalog.Instance
	nextID     int64
	upServices []string // audit trail of UpsertService calls: "<app>:<name>"
	upInsts    []string // audit trail of UpsertInstance calls: "<service>:<instance>"
	errService error
	errInst    error
	maxInst    int
}

func newFakeServices() *fakeServices {
	return &fakeServices{
		services:  make(map[int64]catalog.Service),
		instances: make(map[int64][]catalog.Instance),
		nextID:    1000,
		maxInst:   catalog.MaxInstancesPerService,
	}
}

func (f *fakeServices) UpsertService(_ context.Context, appID int64, name string, seenUS int64) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.errService != nil {
		return 0, f.errService
	}
	f.upServices = append(f.upServices, fmt.Sprintf("%d:%s", appID, name))
	for id, s := range f.services {
		if s.AppID == appID && s.Name == name {
			s.Touch(seenUS)
			f.services[id] = s
			return id, nil
		}
	}
	f.nextID++
	s := catalog.Service{ID: f.nextID, AppID: appID, Name: name}
	s.Touch(seenUS)
	f.services[s.ID] = s
	return s.ID, nil
}

func (f *fakeServices) GetService(_ context.Context, appID int64, name string) (*catalog.Service, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range f.services {
		if s.AppID == appID && s.Name == name {
			out := s
			return &out, nil
		}
	}
	return nil, catalog.ErrNotFound
}

func (f *fakeServices) ListServices(_ context.Context, appID *int64) ([]catalog.Service, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []catalog.Service
	for _, s := range f.services {
		if appID != nil && s.AppID != *appID {
			continue
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].AppID < out[j].AppID
	})
	return out, nil
}

func (f *fakeServices) UpsertInstance(_ context.Context, inst catalog.Instance) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.errInst != nil {
		return false, f.errInst
	}
	f.upInsts = append(f.upInsts, fmt.Sprintf("%d:%s", inst.ServiceID, inst.Instance))
	list := f.instances[inst.ServiceID]
	for i := range list {
		if list[i].Instance == inst.Instance {
			list[i].Touch(inst.LastSeenUS, inst.Attributes())
			return false, nil
		}
	}
	if len(list) >= f.maxInst {
		return false, nil
	}
	list = append(list, inst)
	f.instances[inst.ServiceID] = list
	return true, nil
}

func (f *fakeServices) ListInstances(_ context.Context, serviceID int64) ([]catalog.Instance, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := append([]catalog.Instance(nil), f.instances[serviceID]...)
	sort.Slice(out, func(i, j int) bool { return out[i].LastSeenUS > out[j].LastSeenUS })
	return out, nil
}

func (f *fakeServices) ListInstancesByServices(_ context.Context, serviceIDs []int64) ([]catalog.Instance, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []catalog.Instance
	for _, id := range serviceIDs {
		out = append(out, f.instances[id]...)
	}
	return out, nil
}

func (f *fakeServices) addService(id, appID int64, name string, lastSeenUS int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.services[id] = catalog.Service{ID: id, AppID: appID, Name: name, FirstSeenUS: lastSeenUS - 1000, LastSeenUS: lastSeenUS}
}

func (f *fakeServices) addInstance(serviceID int64, name, lang, version string, lastSeenUS int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.instances[serviceID] = append(f.instances[serviceID], catalog.Instance{
		ServiceID: serviceID, Instance: name, Lang: lang, Version: version, LastSeenUS: lastSeenUS,
	})
}

func (f *fakeServices) serviceWrites() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.upServices)
}

func (f *fakeServices) instanceWrites() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.upInsts)
}

// fakeUsage is an in-memory catalog.UsageRepository.
type fakeUsage struct {
	mu        sync.Mutex
	rows      map[string]catalog.UsageRow // "<service>/<hour>/<node>"
	busy      int                         // concurrent UpsertNodeHourly calls
	maxBusy   int
	upserts   int
	errUps    error
	sumCalls  int
	lastRng   kernel.TimeRange
	lastApp   *int64
	lastBatch []catalog.UsageRow
}

func newFakeUsage() *fakeUsage {
	return &fakeUsage{rows: make(map[string]catalog.UsageRow)}
}

func usageRowKey(serviceID, hourUS int64, node string) string {
	return fmt.Sprintf("%d/%d/%s", serviceID, hourUS, node)
}

func (f *fakeUsage) UpsertNodeHourly(_ context.Context, rows []catalog.UsageRow) error {
	f.mu.Lock()
	f.busy++
	if f.busy > f.maxBusy {
		f.maxBusy = f.busy
	}
	err := f.errUps
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.busy--
		f.mu.Unlock()
	}()
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.upserts++
	f.lastBatch = append([]catalog.UsageRow(nil), rows...)
	for _, r := range rows {
		f.rows[usageRowKey(r.ServiceID, r.HourUS, r.NodeID)] = r
	}
	return nil
}

func (f *fakeUsage) SumByService(_ context.Context, rng kernel.TimeRange, appID *int64) (map[int64]catalog.UsageTotals, error) {
	if rng.IsZero() {
		return nil, kernel.ErrTimeRangeRequired
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sumCalls++
	f.lastRng = rng
	f.lastApp = appID
	out := make(map[int64]catalog.UsageTotals)
	for _, r := range f.rows {
		if appID != nil && r.AppID != *appID {
			continue
		}
		if r.HourUS < rng.FromUS() || r.HourUS >= rng.ToUS() {
			continue
		}
		t := out[r.ServiceID]
		t.Add(catalog.UsageTotals{
			Records: r.Records, Bytes: r.Bytes, DroppedRecords: r.DroppedRecords,
			DroppedBytes: r.DroppedBytes, WarnCount: r.WarnCount, ErrorCount: r.ErrorCount,
		})
		out[r.ServiceID] = t
	}
	return out, nil
}

func (f *fakeUsage) SumByHour(_ context.Context, rng kernel.TimeRange, serviceIDs []int64) ([]catalog.UsagePoint, error) {
	if rng.IsZero() {
		return nil, kernel.ErrTimeRangeRequired
	}
	if serviceIDs != nil && len(serviceIDs) == 0 {
		return nil, nil
	}
	want := make(map[int64]bool, len(serviceIDs))
	for _, id := range serviceIDs {
		want[id] = true
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	byHour := make(map[int64]catalog.UsagePoint)
	for _, r := range f.rows {
		if r.HourUS < rng.FromUS() || r.HourUS >= rng.ToUS() {
			continue
		}
		if serviceIDs != nil && !want[r.ServiceID] {
			continue
		}
		p := byHour[r.HourUS]
		p.HourUS = r.HourUS
		p.Records += r.Records
		p.Bytes += r.Bytes
		p.DroppedRecords += r.DroppedRecords
		p.DroppedBytes += r.DroppedBytes
		p.WarnCount += r.WarnCount
		p.ErrorCount += r.ErrorCount
		byHour[r.HourUS] = p
	}
	out := make([]catalog.UsagePoint, 0, len(byHour))
	for _, p := range byHour {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].HourUS < out[j].HourUS })
	return out, nil
}

func (f *fakeUsage) addRow(r catalog.UsageRow) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rows[usageRowKey(r.ServiceID, r.HourUS, r.NodeID)] = r
}

func (f *fakeUsage) row(serviceID, hourUS int64, node string) (catalog.UsageRow, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.rows[usageRowKey(serviceID, hourUS, node)]
	return r, ok
}

func (f *fakeUsage) rowCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.rows)
}

func (f *fakeUsage) batch() []catalog.UsageRow {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]catalog.UsageRow(nil), f.lastBatch...)
}

func (f *fakeUsage) upsertCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.upserts
}

// fakeResolver is a ServiceIDResolver with a fixed mapping and call counting.
type fakeResolver struct {
	mu    sync.Mutex
	ids   map[string]int64
	next  int64
	calls int
	err   error
}

func newFakeResolver() *fakeResolver {
	return &fakeResolver{ids: make(map[string]int64), next: 5000}
}

func (f *fakeResolver) ServiceID(_ context.Context, appID int64, service string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return 0, f.err
	}
	key := fmt.Sprintf("%d/%s", appID, service)
	if id, ok := f.ids[key]; ok {
		return id, nil
	}
	f.next++
	f.ids[key] = f.next
	return f.next, nil
}

func (f *fakeResolver) id(appID int64, service string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ids[fmt.Sprintf("%d/%s", appID, service)]
}

func (f *fakeResolver) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

var errBoom = errors.New("boom")
