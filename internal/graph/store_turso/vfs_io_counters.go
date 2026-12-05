package store_turso

import (
	"sync"
	"sync/atomic"
	"time"
)

const (
	vfsFileOther = iota
	vfsFileMain
	vfsFileWAL
)

type vfsIOCounters struct {
	readCalls, readNanos, readBytes    atomic.Int64
	writeCalls, writeNanos, writeBytes atomic.Int64
}

var (
	vfsIO          [3][2]vfsIOCounters
	vfsFileKinds   sync.Map
	vfsWriterTLS   atomic.Uintptr
	vfsIOInstalled atomic.Bool
)

// VFSIOMark is a sample of the page I/O counters, process-wide.
type VFSIOMark struct {
	Available                          bool
	fallbackWAL                        WALWriteMark
	ReadCalls, ReadNanos, ReadBytes    [3][2]int64
	WriteCalls, WriteNanos, WriteBytes [3][2]int64
	Rows                               RowWriteCounts
	Reindex                            ReindexWriteCounts
	Transactions                       int64
}

func vfsIOMark() VFSIOMark {
	m := VFSIOMark{Available: vfsIOInstalled.Load(), Rows: rowWriteMark(), Reindex: reindexWriteMark(), Transactions: WriteTransactionsBegun()}
	for f := 0; f < 3; f++ {
		for w := 0; w < 2; w++ {
			c := &vfsIO[f][w]
			m.ReadCalls[f][w], m.ReadNanos[f][w], m.ReadBytes[f][w] = c.readCalls.Load(), c.readNanos.Load(), c.readBytes.Load()
			m.WriteCalls[f][w], m.WriteNanos[f][w], m.WriteBytes[f][w] = c.writeCalls.Load(), c.writeNanos.Load(), c.writeBytes.Load()
		}
	}
	return m
}

// VFSIOSplit is one lap's page I/O.
type VFSIOSplit struct {
	OtherWALWriteBytes                                             int64
	WALReset                                                       bool
	WriterMainReads, WriterWALReads, OtherMainReads, OtherWALReads int64
	WriterMainReadTime, WriterWALReadTime                          time.Duration
	OtherMainReadTime, OtherWALReadTime                            time.Duration
	WriterMainWrites, WriterWALWrites, OtherMainWrites             int64
	WriterMainWriteTime, WriterWALWriteTime, OtherMainWriteTime    time.Duration
	WriterMainWriteBytes, WriterWALWriteBytes, OtherMainWriteBytes int64
	Rows                                                           RowWriteCounts
	Reindex                                                        ReindexWriteCounts
	Transactions                                                   int64
}

func WriteMark() VFSIOMark { return vfsIOMark() }

func (s *Store) WriteMark() VFSIOMark {
	m := vfsIOMark()
	if !m.Available {
		m.fallbackWAL = s.WALWriteMark()
	}
	return m
}

func (d VFSIOSplit) WALBytes() int64 { return d.WriterWALWriteBytes + d.OtherWALWriteBytes }

func (m VFSIOMark) Since(prev VFSIOMark) VFSIOSplit {
	d := func(a, b [3][2]int64, f, w int) int64 { return a[f][w] - b[f][w] }
	split := VFSIOSplit{
		OtherWALWriteBytes:   d(m.WriteBytes, prev.WriteBytes, vfsFileWAL, 0),
		Rows:                 m.Rows.Since(prev.Rows),
		Reindex:              m.Reindex.Since(prev.Reindex),
		Transactions:         m.Transactions - prev.Transactions,
		WriterMainWrites:     d(m.WriteCalls, prev.WriteCalls, vfsFileMain, 1),
		WriterMainWriteTime:  time.Duration(d(m.WriteNanos, prev.WriteNanos, vfsFileMain, 1)),
		WriterMainWriteBytes: d(m.WriteBytes, prev.WriteBytes, vfsFileMain, 1),
		WriterMainReads:      d(m.ReadCalls, prev.ReadCalls, vfsFileMain, 1),
		WriterWALReads:       d(m.ReadCalls, prev.ReadCalls, vfsFileWAL, 1),
		OtherMainReads:       d(m.ReadCalls, prev.ReadCalls, vfsFileMain, 0),
		OtherWALReads:        d(m.ReadCalls, prev.ReadCalls, vfsFileWAL, 0),
		WriterMainReadTime:   time.Duration(d(m.ReadNanos, prev.ReadNanos, vfsFileMain, 1)),
		WriterWALReadTime:    time.Duration(d(m.ReadNanos, prev.ReadNanos, vfsFileWAL, 1)),
		OtherMainReadTime:    time.Duration(d(m.ReadNanos, prev.ReadNanos, vfsFileMain, 0)),
		OtherWALReadTime:     time.Duration(d(m.ReadNanos, prev.ReadNanos, vfsFileWAL, 0)),
		WriterWALWrites:      d(m.WriteCalls, prev.WriteCalls, vfsFileWAL, 1),
		OtherMainWrites:      d(m.WriteCalls, prev.WriteCalls, vfsFileMain, 0),
		WriterWALWriteTime:   time.Duration(d(m.WriteNanos, prev.WriteNanos, vfsFileWAL, 1)),
		OtherMainWriteTime:   time.Duration(d(m.WriteNanos, prev.WriteNanos, vfsFileMain, 0)),
		WriterWALWriteBytes:  d(m.WriteBytes, prev.WriteBytes, vfsFileWAL, 1),
		OtherMainWriteBytes:  d(m.WriteBytes, prev.WriteBytes, vfsFileMain, 0),
	}
	if !m.Available {
		wal := WALWrittenBetween(prev.fallbackWAL, m.fallbackWAL)
		if wal.Valid {
			split.WriterWALWriteBytes = wal.Bytes
			split.WALReset = wal.Reset
		}
	}
	return split
}
