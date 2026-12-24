package repl

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/kirillidk/distributed-kv-storage/api/sharding"
	raftv1 "github.com/kirillidk/distributed-kv-storage/internal/repl/gen/go/repl/raft/v1"
	"google.golang.org/protobuf/proto"
)

var (
	ErrChecksum = errors.New("WAL checksum mismatch")
	ErrOffset   = errors.New("invalid WAL offset")
	ErrTerm     = errors.New("invalid WAL term")
)

const walHeaderSize = 12
const walTermHeaderSize = 20
const walControlHeaderSize = 28
const walChecksumSize = 4
const walTermFlag uint32 = 1 << 31

// WAL stores big-endian records: uint32 payload size, uint64 offset, payload,
// uint32 IEEE CRC32 of the header and payload. Offset is the cumulative payload
// size, matching EngineService.Apply; framing bytes do not count.
// Term-bearing records set the high bit of the size, complement the offset,
// and add a uint64 term after it. Complementing the offset makes a damaged
// format bit fail offset validation instead of looking like an incomplete tail.
// Legacy records remain readable and have term zero. The term flag with a
// zero size is reserved for control records. After offset and term, they carry
// uint32 body size and uint32 kind. The offset is unchanged. The body is a
// Configuration protobuf or empty for NOOP, covered by the same checksum.
// A WAL file must have a single owner. Methods are safe for concurrent use.
type WAL struct {
	mu         sync.Mutex
	metaMu     sync.RWMutex
	file       walFile
	lastOffset uint64
	end        int64
	records    []walRecord
}

type walFile interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
	Name() string
	Stat() (os.FileInfo, error)
	Truncate(int64) error
	Sync() error
}

type walRecord struct {
	term, offset  uint64
	end           int64
	kind          raftv1.LogEntryKind
	configuration *raftv1.Configuration
	configIndex   uint64
}

type walEntry struct {
	Term          uint64
	Offset        uint64
	Payload       []byte
	Kind          raftv1.LogEntryKind
	Configuration *raftv1.Configuration
}

func OpenWAL(path string) (*WAL, error) {
	return openWAL(path, 0)
}

func openWAL(path string, committed uint64) (*WAL, error) {
	flags := os.O_RDWR
	if committed == 0 {
		flags |= os.O_CREATE
	}
	f, err := os.OpenFile(path, flags, 0600)
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}
	w := &WAL{file: f}
	if err := w.scan(0, committed, nil); err != nil {
		f.Close()
		return nil, err
	}
	// Persist both the file inode and its directory entry before accepting writes.
	if err := f.Sync(); err != nil {
		f.Close()
		return nil, fmt.Errorf("sync WAL: %w", err)
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		f.Close()
		return nil, fmt.Errorf("sync WAL directory: %w", err)
	}
	return w, nil
}

// Bind the log to its keyspace before starting Raft. A WAL written before
// sharding was introduced belongs to the original, single-shard layout.
func (w *WAL) bindShard(nodeID string, shard sharding.Assignment) error {
	path := w.file.Name() + ".shard"
	type binding struct {
		sharding.Assignment
		NodeID string `json:"node_id"`
		Hash   string `json:"hash"`
	}
	want := binding{Assignment: shard, NodeID: nodeID, Hash: "crc32-ieee"}
	data, err := os.ReadFile(path)
	switch {
	case err == nil:
		var existing binding
		if json.Unmarshal(data, &existing) == nil && existing == want {
			return nil
		}
		// Upgrade the previous numeric assignment only if it owns the same keyspace.
		if string(data) != fmt.Sprintf("crc32-ieee %d %d\n", shard.Index, shard.Count) {
			return fmt.Errorf("WAL assignment in %s differs from cluster %q, shard %q, node %q", path, shard.ClusterID, shard.ShardID, nodeID)
		}
	case !errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("read WAL shard assignment: %w", err)
	case shard.Count != 1:
		if index, _ := w.LastEntry(); index != 0 {
			return errors.New("existing single-shard WAL requires data migration before enabling sharding")
		}
	}
	data, err = json.Marshal(want)
	if err != nil {
		return err
	}
	if err := writeStateFile(path, data); err != nil {
		return fmt.Errorf("persist WAL shard assignment: %w", err)
	}
	return nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

// Sync each new directory entry in its parent before using it for replica data.
func ensureDirectory(path string) error {
	path = filepath.Clean(path)
	info, err := os.Stat(path)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%q is not a directory", path)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(path)
	if err := ensureDirectory(parent); err != nil {
		return err
	}
	if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return syncDirectory(parent)
}

func (w *WAL) LastOffset() uint64 {
	w.metaMu.RLock()
	defer w.metaMu.RUnlock()
	return w.lastOffset
}

// LastEntry returns the Raft record index and term as one consistent snapshot.
// Metadata reads do not wait for Replay's engine callbacks, so engine recovery
// cannot block elections or heartbeats.
func (w *WAL) LastEntry() (index, term uint64) {
	w.metaMu.RLock()
	defer w.metaMu.RUnlock()
	if len(w.records) == 0 {
		return 0, 0
	}
	return uint64(len(w.records)), w.records[len(w.records)-1].term
}

func (w *WAL) Matches(index, term uint64) bool {
	w.metaMu.RLock()
	defer w.metaMu.RUnlock()
	if index == 0 {
		return term == 0
	}
	return index <= uint64(len(w.records)) && w.records[index-1].term == term
}

// EntryMeta maps a Raft record index to the engine byte offset and term.
// Index zero denotes the empty prefix.
func (w *WAL) EntryMeta(index uint64) (offset, term uint64, err error) {
	w.metaMu.RLock()
	defer w.metaMu.RUnlock()
	if index == 0 {
		return 0, 0, nil
	}
	if index > uint64(len(w.records)) {
		return 0, 0, ErrOffset
	}
	r := w.records[index-1]
	return r.offset, r.term, nil
}

// IndexAtOffset returns the index of the data record ending at offset, or
// zero for a fresh engine. Configuration records at the same offset are
// traversed separately up to the committed index.
func (w *WAL) IndexAtOffset(offset uint64) (uint64, error) {
	w.metaMu.RLock()
	defer w.metaMu.RUnlock()
	if offset == 0 {
		return 0, nil
	}
	i := sort.Search(len(w.records), func(i int) bool { return w.records[i].offset >= offset })
	if i == len(w.records) || w.records[i].offset != offset {
		return 0, ErrOffset
	}
	return uint64(i + 1), nil
}

// configurationAt returns the last configuration at or before index. The
// returned message belongs to the WAL and is immutable.
func (w *WAL) configurationAt(index uint64) (uint64, *raftv1.Configuration) {
	w.metaMu.RLock()
	defer w.metaMu.RUnlock()
	if index == 0 {
		return 0, nil
	}
	index = w.records[index-1].configIndex
	if index == 0 {
		return 0, nil
	}
	return index, w.records[index-1].configuration
}

// Log matching already checks the term. For service records also reject a
// different kind or configuration at an ostensibly identical position.
func (w *WAL) controlMatches(index uint64, entry *raftv1.LogEntry) bool {
	w.metaMu.RLock()
	defer w.metaMu.RUnlock()
	r := w.records[index-1]
	return r.kind == entry.Kind && proto.Equal(r.configuration, entry.Configuration)
}

type recordHeader struct {
	size, length int
	term, offset uint64
	kind         raftv1.LogEntryKind
}

// The first twelve bytes suffice for both historical formats. An incomplete
// control or term header can only be discarded beyond the committed prefix.
func readRecordHeader(data []byte) (recordHeader, error) {
	size := binary.BigEndian.Uint32(data)
	h := recordHeader{length: walHeaderSize, size: int(size &^ walTermFlag), offset: binary.BigEndian.Uint64(data[4:])}
	if size&walTermFlag != 0 {
		h.length = walTermHeaderSize
		h.offset = ^h.offset
		if size == walTermFlag {
			h.length = walControlHeaderSize
		}
	}
	if len(data) < h.length {
		return h, io.ErrUnexpectedEOF
	}
	if h.length >= walTermHeaderSize {
		h.term = binary.BigEndian.Uint64(data[walHeaderSize:])
	}
	if h.length == walControlHeaderSize {
		h.size = int(binary.BigEndian.Uint32(data[walTermHeaderSize:]))
		h.kind = raftv1.LogEntryKind(binary.BigEndian.Uint32(data[24:]))
		if h.term == 0 {
			return h, ErrTerm
		}
		switch {
		case h.kind == entryConfiguration && h.size > 0 && h.size <= maxConfigurationSize:
		case h.kind == entryNoop && h.size == 0:
		default:
			return h, errors.New("unknown WAL control record or invalid body size")
		}
	}
	return h, nil
}

func (h recordHeader) validOffset(last uint64) bool {
	if h.length == walControlHeaderSize {
		return h.offset == last
	}
	return h.size != 0 && uint64(h.size) <= math.MaxUint64-last && h.offset == last+uint64(h.size)
}

// ReadEntry returns an owned, checksum-validated entry. No WAL lock needs to
// be held while sending it to a peer or applying it to the engine.
func (w *WAL) ReadEntry(index uint64) (walEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if index == 0 || index > uint64(len(w.records)) {
		return walEntry{}, ErrOffset
	}
	r := w.records[index-1]
	var start int64
	var last uint64
	if index > 1 {
		prev := w.records[index-2]
		start, last = prev.end, prev.offset
	}
	data := make([]byte, r.end-start)
	if _, err := w.file.ReadAt(data, start); err != nil {
		return walEntry{}, err
	}
	end := len(data) - walChecksumSize
	if crc32.ChecksumIEEE(data[:end]) != binary.BigEndian.Uint32(data[end:]) {
		return walEntry{}, ErrChecksum
	}
	h, err := readRecordHeader(data[:end])
	if err != nil {
		return walEntry{}, err
	}
	if !h.validOffset(last) || h.offset != r.offset || h.kind != r.kind || h.size != end-h.length {
		return walEntry{}, ErrOffset
	}
	if h.term != r.term {
		return walEntry{}, ErrTerm
	}
	entry := walEntry{Term: h.term, Offset: h.offset, Kind: h.kind}
	switch h.kind {
	case entryData:
		entry.Payload = data[h.length:end]
	case entryConfiguration:
		entry.Configuration, err = decodeConfiguration(data[h.length:end])
	}
	return entry, err
}

// TruncateAfter durably removes a conflicting suffix. The Raft caller must
// ensure that index is at or beyond its committed prefix.
func (w *WAL) TruncateAfter(index uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if index > uint64(len(w.records)) {
		return ErrOffset
	}
	if index == uint64(len(w.records)) {
		return nil
	}
	var end int64
	var offset uint64
	if index > 0 {
		end, offset = w.records[index-1].end, w.records[index-1].offset
	}
	if err := w.file.Truncate(end); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	w.end = end
	w.metaMu.Lock()
	w.records = w.records[:index]
	w.lastOffset = offset
	w.metaMu.Unlock()
	return nil
}

// Append persists a payload before returning its end offset.
// It writes the legacy format, with term zero.
func (w *WAL) Append(payload []byte) (uint64, error) {
	return w.append(0, payload, false, entryData, nil)
}

// AppendTerm persists the term and payload in the same checksummed record.
func (w *WAL) AppendTerm(term uint64, payload []byte) (uint64, error) {
	return w.append(term, payload, true, entryData, nil)
}

func (w *WAL) appendRaft(entry *raftv1.LogEntry) (uint64, error) {
	switch entry.Kind {
	case entryData:
		return w.AppendTerm(entry.Term, entry.Payload)
	case entryConfiguration:
		if err := validateConfiguration(entry.Configuration); err != nil {
			return 0, err
		}
		body, err := proto.Marshal(entry.Configuration)
		if err != nil {
			return 0, err
		}
		return w.append(entry.Term, body, true, entryConfiguration, proto.CloneOf(entry.Configuration))
	case entryNoop:
		return w.append(entry.Term, nil, true, entryNoop, nil)
	default:
		return 0, errors.New("unknown Raft entry kind")
	}
}

func (w *WAL) append(term uint64, payload []byte, withTerm bool, kind raftv1.LogEntryKind, config *raftv1.Configuration) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if kind == entryData && (len(payload) == 0 || uint64(len(payload)) >= uint64(walTermFlag)) {
		return 0, errors.New("WAL payload size must be between 1 and int32 max")
	}
	if kind != entryData && term == 0 {
		return 0, ErrTerm
	}
	if len(w.records) > 0 && term < w.records[len(w.records)-1].term {
		return 0, ErrTerm
	}
	offset := w.lastOffset
	if kind == entryData {
		if uint64(len(payload)) > math.MaxUint64-offset {
			return 0, ErrOffset
		}
		offset += uint64(len(payload))
	}
	position, err := w.writeRecord(w.end, term, offset, payload, withTerm, kind)
	if err != nil {
		return 0, w.rollback(err)
	}
	if err := w.file.Sync(); err != nil {
		return 0, w.rollback(err)
	}
	w.end = position
	w.metaMu.Lock()
	w.lastOffset = offset
	w.records = addRecord(w.records, term, offset, position, kind, config)
	w.metaMu.Unlock()
	return offset, nil
}

// A follower may receive many data records in one AppendEntries. Flush the
// entire matching suffix before exposing any of its indexes or replying.
// Control records use appendRaft individually to retain their commit barriers.
func (w *WAL) appendDataBatch(entries []*raftv1.LogEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	offset, position, records := w.lastOffset, w.end, w.records
	for _, entry := range entries {
		if entry.Kind != entryData || len(entry.Payload) == 0 || uint64(len(entry.Payload)) >= uint64(walTermFlag) || uint64(len(entry.Payload)) > math.MaxUint64-offset {
			return w.rollback(ErrOffset)
		}
		if len(records) > 0 && entry.Term < records[len(records)-1].term {
			return w.rollback(ErrTerm)
		}
		offset += uint64(len(entry.Payload))
		var err error
		position, err = w.writeRecord(position, entry.Term, offset, entry.Payload, true, entryData)
		if err != nil {
			return w.rollback(err)
		}
		records = addRecord(records, entry.Term, offset, position, entryData, nil)
	}
	if err := w.file.Sync(); err != nil {
		return w.rollback(err)
	}
	w.end = position
	w.metaMu.Lock()
	w.records, w.lastOffset = records, offset
	w.metaMu.Unlock()
	return nil
}

func (w *WAL) writeRecord(position int64, term, offset uint64, payload []byte, withTerm bool, kind raftv1.LogEntryKind) (int64, error) {
	var headerBuffer [walControlHeaderSize]byte
	header := headerBuffer[:walHeaderSize]
	binary.BigEndian.PutUint32(header, uint32(len(payload)))
	binary.BigEndian.PutUint64(header[4:], offset)
	if withTerm {
		header = headerBuffer[:walTermHeaderSize]
		binary.BigEndian.PutUint32(header, uint32(len(payload))|walTermFlag)
		binary.BigEndian.PutUint64(header[4:], ^offset)
		binary.BigEndian.PutUint64(header[12:], term)
	}
	if kind != entryData {
		header = headerBuffer[:walControlHeaderSize]
		binary.BigEndian.PutUint32(header, walTermFlag)
		binary.BigEndian.PutUint32(header[20:], uint32(len(payload)))
		binary.BigEndian.PutUint32(header[24:], uint32(kind))
	}
	hash := crc32.NewIEEE()
	hash.Write(header)
	hash.Write(payload)
	checksum := make([]byte, walChecksumSize)
	binary.BigEndian.PutUint32(checksum, hash.Sum32())
	for _, part := range [][]byte{header, payload, checksum} {
		n, err := w.file.WriteAt(part, position)
		if err == nil && n != len(part) {
			err = io.ErrShortWrite
		}
		if err != nil {
			return 0, err
		}
		position += int64(n)
	}
	return position, nil
}

func (w *WAL) rollback(cause error) error {
	return errors.Join(cause, w.file.Truncate(w.end), w.file.Sync())
}

// Replay validates the file and delivers records after a known engine offset.
// It removes an incomplete final record, including partial framing. The callback
// must not call WAL methods. Payload ownership is transferred to the callback.
func (w *WAL) Replay(after uint64, apply func(offset uint64, payload []byte) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.scan(after, 0, apply)
}

func addRecord(records []walRecord, term, offset uint64, end int64, kind raftv1.LogEntryKind, config *raftv1.Configuration) []walRecord {
	record := walRecord{term: term, offset: offset, end: end, kind: kind, configuration: config}
	if config != nil {
		record.configIndex = uint64(len(records)) + 1
	} else if len(records) != 0 {
		record.configIndex = records[len(records)-1].configIndex
	}
	return append(records, record)
}

func (w *WAL) scan(after, committed uint64, apply func(uint64, []byte) error) error {
	info, err := w.file.Stat()
	if err != nil {
		return err
	}
	var position int64
	var last uint64
	var records []walRecord
	found := after == 0
	headerBuffer := make([]byte, walControlHeaderSize)
	var checksum [walChecksumSize]byte
	hash := crc32.NewIEEE()
	buffer := make([]byte, 32*1024)
	for position < info.Size() {
		remaining := info.Size() - position
		if remaining < walHeaderSize {
			break
		}
		header := headerBuffer[:min(int64(len(headerBuffer)), remaining)]
		if _, err := w.file.ReadAt(header, position); err != nil {
			return err
		}
		h, err := readRecordHeader(header)
		if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("%w at byte %d", err, position)
		}
		length := int64(h.length) + walChecksumSize + int64(h.size)
		if err != nil || length > remaining {
			// Only a consistent header may be an interrupted append.
			if !h.validOffset(last) {
				return fmt.Errorf("%w at byte %d", ErrOffset, position)
			}
			break
		}
		hash.Reset()
		hash.Write(header[:h.length])
		reader := io.NewSectionReader(w.file, position+int64(h.length), int64(h.size))
		var body []byte
		if h.kind == entryConfiguration || (h.kind == entryData && apply != nil && h.offset > after) {
			body, err = io.ReadAll(io.TeeReader(reader, hash))
		} else {
			_, err = io.CopyBuffer(hash, reader, buffer)
		}
		if err != nil {
			return err
		}
		if _, err := w.file.ReadAt(checksum[:], position+length-walChecksumSize); err != nil {
			return err
		}
		if binary.BigEndian.Uint32(checksum[:]) != hash.Sum32() {
			return fmt.Errorf("%w at byte %d", ErrChecksum, position)
		}
		if !h.validOffset(last) {
			return fmt.Errorf("%w at byte %d", ErrOffset, position)
		}
		if len(records) > 0 && h.term < records[len(records)-1].term {
			return fmt.Errorf("%w at byte %d", ErrTerm, position)
		}
		var config *raftv1.Configuration
		if h.kind == entryConfiguration {
			config, err = decodeConfiguration(body)
			if err != nil {
				return fmt.Errorf("invalid WAL configuration at byte %d: %w", position, err)
			}
		}
		records = addRecord(records, h.term, h.offset, position+length, h.kind, config)
		if h.offset == after {
			found = true
		}
		if h.kind == entryData && h.offset > after && apply != nil {
			if !found {
				return ErrOffset
			}
			if err := apply(h.offset, body); err != nil {
				return err
			}
		}
		last = h.offset
		position += length
	}
	if !found {
		return ErrOffset
	}
	if uint64(len(records)) < committed {
		return errors.New("committed Raft prefix is missing from WAL")
	}
	if position != info.Size() {
		if err := w.file.Truncate(position); err != nil {
			return err
		}
		if err := w.file.Sync(); err != nil {
			return err
		}
	}
	w.end = position
	w.metaMu.Lock()
	w.lastOffset = last
	w.records = records
	w.metaMu.Unlock()
	return nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}
