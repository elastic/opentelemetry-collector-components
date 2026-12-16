// Licensed to Elasticsearch B.V. under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Elasticsearch B.V. licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package loadgenreceiver // import "github.com/elastic/opentelemetry-collector-components/receiver/loadgenreceiver"

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/elastic/opentelemetry-collector-components/receiver/loadgenreceiver/internal/list"
)

type replayBatch[T any] interface {
	CopyTo(T)
	MoveTo(T)
}

// replaySource caches the embedded batches and streams batches from configured files.
type replaySource[T replayBatch[T]] struct {
	embedded  *list.LoopingList[T]
	file      JsonlFile
	unmarshal func([]byte) (T, error)
	maxBuffer int
	maxReplay int

	// Workers share one cursor so they replay the file once per pass in total.
	mu       sync.Mutex
	reader   io.ReadCloser
	scanner  *bufio.Scanner
	line     int
	passes   int
	finished bool
}

func newReplaySource[T replayBatch[T]](file JsonlFile, cfg SignalConfig, demo []byte, unmarshal func([]byte) (T, error)) (*replaySource[T], error) {
	maxBuffer := cfg.MaxBufferSize
	if maxBuffer == 0 {
		maxBuffer = maxScannerBufSize
	}
	s := &replaySource[T]{file: file, unmarshal: unmarshal, maxBuffer: maxBuffer, maxReplay: cfg.MaxReplay}
	if file.Path == "" {
		scanner := newJSONLScanner(bytes.NewReader(demo), maxBuffer)
		var batches []T
		for scanner.Scan() {
			batch, err := unmarshal(scanner.Bytes())
			if err != nil {
				return nil, err
			}
			batches = append(batches, batch)
		}
		if err := scanner.Err(); err != nil {
			return nil, err
		}
		s.embedded = list.NewLoopingList(batches, cfg.MaxReplay)
		return s, nil
	}

	// Check the first batch at creation without keeping a file open until Start.
	if err := s.openFile(); err != nil {
		return nil, err
	}
	_, err := s.readFileBatch()
	if err == io.EOF {
		err = s.emptyFileError()
	}
	if err := errors.Join(err, s.closeFile()); err != nil {
		return nil, err
	}
	return s, nil
}

func newJSONLScanner(reader io.Reader, maxBuffer int) *bufio.Scanner {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(nil, maxBuffer)
	return scanner
}

func (s *replaySource[T]) next(dst T) error {
	if s.embedded != nil {
		batch, err := s.embedded.Next()
		if err != nil {
			return err
		}
		batch.CopyTo(dst)
		return nil
	}
	batch, err := s.nextFileBatch()
	if err != nil {
		return err
	}
	batch.MoveTo(dst)
	return nil
}

func (s *replaySource[T]) nextFileBatch() (_ T, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var zero T
	if s.finished {
		return zero, list.ErrLoopLimitReached
	}
	defer func() {
		if err != nil {
			s.finished = true
			if closeErr := s.closeFile(); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}
	}()

	for {
		if s.reader == nil {
			if err := s.openFile(); err != nil {
				return zero, err
			}
		}
		batch, err := s.readFileBatch()
		if err != io.EOF {
			return batch, err
		}
		if s.line == 0 {
			return zero, s.emptyFileError()
		}
		if err := s.closeFile(); err != nil {
			return zero, err
		}
		s.passes++
		if s.maxReplay != 0 && s.passes >= s.maxReplay {
			return zero, list.ErrLoopLimitReached
		}
	}
}

func (s *replaySource[T]) openFile() error {
	r, err := openJSONLFile(s.file)
	if err != nil {
		return fmt.Errorf("open replay file %q: %w", s.file.Path, err)
	}
	s.reader = r
	s.scanner = newJSONLScanner(r, s.maxBuffer)
	s.line = 0
	return nil
}

func (s *replaySource[T]) readFileBatch() (T, error) {
	var zero T
	if !s.scanner.Scan() {
		if err := s.scanner.Err(); err != nil {
			return zero, fmt.Errorf("%s:%d: %w", s.file.Path, s.line+1, err)
		}
		return zero, io.EOF
	}
	s.line++
	batch, err := s.unmarshal(s.scanner.Bytes())
	if err != nil {
		return zero, fmt.Errorf("%s:%d: %w", s.file.Path, s.line, err)
	}
	return batch, nil
}

func (s *replaySource[T]) emptyFileError() error {
	return fmt.Errorf("%s: no batches", s.file.Path)
}

// Call closeFile with the cursor locked or when no workers are running.
func (s *replaySource[T]) closeFile() error {
	if s.reader == nil {
		return nil
	}
	err := s.reader.Close()
	s.reader, s.scanner = nil, nil
	if err != nil {
		return fmt.Errorf("close replay file %q: %w", s.file.Path, err)
	}
	return nil
}
