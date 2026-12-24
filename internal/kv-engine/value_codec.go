package kvengine

import (
	"bytes"
	"compress/flate"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
)

type ValueCompression string

const (
	CompressionNone  ValueCompression = "none"
	CompressionFlate ValueCompression = "flate"

	minCompressionSize = 1024
)

var errCorruptValue = errors.New("corrupt stored value")

type storedValue struct {
	data        string
	logicalSize int
	compressed  bool
}

var flateWriters = sync.Pool{New: func() any {
	writer, err := flate.NewWriter(io.Discard, flate.BestSpeed)
	if err != nil {
		panic(err) // BestSpeed is a valid constant.
	}
	return writer
}}

func encodeValue(value string, mode ValueCompression) storedValue {
	if mode == CompressionFlate && len(value) >= minCompressionSize {
		var output bytes.Buffer
		writer := flateWriters.Get().(*flate.Writer)
		writer.Reset(&output)
		_, writeErr := writer.Write([]byte(value))
		closeErr := writer.Close()
		writer.Reset(io.Discard)
		flateWriters.Put(writer)

		if writeErr == nil && closeErr == nil && output.Len() < len(value) {
			return storedValue{data: output.String(), logicalSize: len(value), compressed: true}
		}
	}
	return storedValue{data: strings.Clone(value), logicalSize: len(value)}
}

func (v storedValue) decode() (string, error) {
	if !v.compressed {
		return v.data, nil
	}
	if v.logicalSize < minCompressionSize {
		return "", fmt.Errorf("%w: invalid original length %d", errCorruptValue, v.logicalSize)
	}
	source := strings.NewReader(v.data)
	reader := flate.NewReader(source)
	defer reader.Close()

	value := make([]byte, v.logicalSize)
	if _, err := io.ReadFull(reader, value); err != nil {
		return "", fmt.Errorf("%w: %v", errCorruptValue, err)
	}
	// Reading again checks that the decoder reached the end of the stream
	// at exactly the recorded length, even if ReadFull filled the buffer.
	var extra [1]byte
	if n, err := reader.Read(extra[:]); n != 0 || err != io.EOF || source.Len() != 0 {
		return "", fmt.Errorf("%w: stream does not end at the recorded length", errCorruptValue)
	}
	return string(value), nil
}
