package telemetry

import (
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type AsyncCSVWriter struct {
	mu            sync.Mutex
	filePath      string
	header        []string
	ch            chan []string
	archiveWeekly bool
	file          *os.File
	writer        *csv.Writer
	currentYear   int
	currentWeek   int
	stopCh        chan struct{}
	doneCh        chan struct{}
	closed        bool
}

var (
	writersLock   sync.Mutex
	globalWriters []*AsyncCSVWriter
	ticksWriter   *AsyncCSVWriter
	patternWriter *AsyncCSVWriter
)

func NewAsyncCSVWriter(filePath string, header []string, archiveWeekly bool) *AsyncCSVWriter {
	w := newAsyncCSVWriter(filePath, header, archiveWeekly)

	writersLock.Lock()
	globalWriters = append(globalWriters, w)
	writersLock.Unlock()

	return w
}

// newAsyncCSVWriter creates a writer without registering it globally.
// Callers that already hold writersLock must use this helper to avoid
// trying to acquire the same non-reentrant mutex twice.
func newAsyncCSVWriter(filePath string, header []string, archiveWeekly bool) *AsyncCSVWriter {
	w := &AsyncCSVWriter{
		filePath:      filePath,
		header:        header,
		ch:            make(chan []string, 10000),
		archiveWeekly: archiveWeekly,
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}

	w.initFile()
	go w.worker()

	return w
}

func (w *AsyncCSVWriter) initFile() {
	dir := filepath.Dir(w.filePath)
	_ = os.MkdirAll(dir, 0755)

	now := time.Now()
	y, week := now.ISOWeek()
	w.currentYear = y
	w.currentWeek = week

	// Check if existing file needs weekly rotation before starting
	if w.archiveWeekly {
		info, err := os.Stat(w.filePath)
		if err == nil && info.Size() > 0 {
			modY, modW := info.ModTime().ISOWeek()
			if modY != y || modW != week {
				w.rotateFile(modY, modW)
			}
		}
	}

	f, err := os.OpenFile(w.filePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		fmt.Printf("[AsyncCSV] Error opening %s: %v\n", w.filePath, err)
		return
	}
	w.file = f
	w.writer = csv.NewWriter(f)

	info, err := f.Stat()
	if err == nil && info.Size() == 0 && len(w.header) > 0 {
		_ = w.writer.Write(w.header)
		w.writer.Flush()
	}
}

func (w *AsyncCSVWriter) rotateFile(year, week int) {
	archiveDir := filepath.Join(filepath.Dir(w.filePath), "archive")
	_ = os.MkdirAll(archiveDir, 0755)

	baseName := filepath.Base(w.filePath)
	ext := filepath.Ext(baseName)
	rawName := strings.TrimSuffix(baseName, ext)
	archiveName := fmt.Sprintf("%s_Week_%04d_W%02d%s", rawName, year, week, ext)
	archivePath := filepath.Join(archiveDir, archiveName)

	if w.file != nil {
		w.writer.Flush()
		_ = w.file.Close()
		w.file = nil
	}

	_ = os.Rename(w.filePath, archivePath)
	fmt.Printf("[AsyncCSV] Archived weekly log to: %s\n", archivePath)
}

func (w *AsyncCSVWriter) checkWeeklyRotation() {
	if !w.archiveWeekly {
		return
	}
	y, week := time.Now().ISOWeek()
	if y != w.currentYear || week != w.currentWeek {
		w.rotateFile(w.currentYear, w.currentWeek)
		w.currentYear = y
		w.currentWeek = week

		f, err := os.OpenFile(w.filePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err == nil {
			w.file = f
			w.writer = csv.NewWriter(f)
			if len(w.header) > 0 {
				_ = w.writer.Write(w.header)
				w.writer.Flush()
			}
		}
	}
}

func (w *AsyncCSVWriter) WriteRecord(record []string) {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.mu.Unlock()

	select {
	case w.ch <- record:
	default:
		// Drop record if channel is full to prevent memory leak / deadlock
	}
}

func (w *AsyncCSVWriter) worker() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	defer close(w.doneCh)

	for {
		select {
		case record, ok := <-w.ch:
			if !ok {
				w.flushRemaining()
				return
			}
			w.checkWeeklyRotation()
			if w.writer != nil {
				_ = w.writer.Write(record)
			}
		case <-ticker.C:
			w.mu.Lock()
			if w.writer != nil {
				w.writer.Flush()
			}
			w.mu.Unlock()
		case <-w.stopCh:
			w.flushRemaining()
			return
		}
	}
}

func (w *AsyncCSVWriter) flushRemaining() {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Drain any remaining records in channel
	for {
		select {
		case record := <-w.ch:
			if w.writer != nil {
				_ = w.writer.Write(record)
			}
		default:
			goto finish
		}
	}

finish:
	if w.writer != nil {
		w.writer.Flush()
	}
	if w.file != nil {
		_ = w.file.Close()
		w.file = nil
	}
}

func (w *AsyncCSVWriter) Close() {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.closed = true
	close(w.stopCh)
	w.mu.Unlock()
	<-w.doneCh
}

// Global Writer Helpers
func InitTicksWriter(filePath string, archiveWeekly bool) *AsyncCSVWriter {
	writersLock.Lock()
	defer writersLock.Unlock()
	if ticksWriter == nil {
		header := []string{"Timestamp", "Symbol", "Underlying", "Price", "Qty", "IV%", "UnderlyingPrice", "TotalVol"}
		ticksWriter = newAsyncCSVWriter(filePath, header, archiveWeekly)
		globalWriters = append(globalWriters, ticksWriter)
	}
	return ticksWriter
}

func GetTicksWriter() *AsyncCSVWriter {
	writersLock.Lock()
	defer writersLock.Unlock()
	return ticksWriter
}

func InitPatternsWriter(filePath string, archiveWeekly bool) *AsyncCSVWriter {
	writersLock.Lock()
	defer writersLock.Unlock()
	if patternWriter == nil {
		header := []string{"Timestamp", "Symbol", "Event", "Price", "Qty", "IV%", "Underlying", "Level"}
		patternWriter = newAsyncCSVWriter(filePath, header, archiveWeekly)
		globalWriters = append(globalWriters, patternWriter)
	}
	return patternWriter
}

func GetPatternsWriter() *AsyncCSVWriter {
	writersLock.Lock()
	defer writersLock.Unlock()
	return patternWriter
}

func CloseAllAsyncWriters() {
	writersLock.Lock()
	defer writersLock.Unlock()
	for _, w := range globalWriters {
		w.Close()
	}
	globalWriters = nil
	ticksWriter = nil
	patternWriter = nil
}
