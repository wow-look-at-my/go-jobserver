// Spec decoding, quarantine and file movement for spool entries.

package spool

import (
	"bytes"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"github.com/wow-look-at-my/go-jobserver/jobserver"
)

// decode reads a file into a new value of the spec type. A body that is not JSON goes to the type's UnmarshalText, when it has one.
func (s *Spool) decode(name string, body []byte) (reflect.Value, error) {
	text := bytes.TrimSpace(body)
	if len(text) == 0 {
		return reflect.Value{}, errors.New("the file is empty")
	}
	ptr := s.specType
	if ptr.Kind() != reflect.Pointer {
		ptr = reflect.PointerTo(ptr)
	}
	v := reflect.New(ptr.Elem())
	tu, isText := v.Interface().(encoding.TextUnmarshaler)
	var err error
	switch {
	case text[0] == '{' || text[0] == '[' || !isText:
		err = json.Unmarshal(text, v.Interface())
	case text[0] == '"':
		if err = json.Unmarshal(text, v.Interface()); err != nil {
			v = reflect.New(ptr.Elem())
			err = v.Interface().(encoding.TextUnmarshaler).UnmarshalText(text)
		}
	default:
		err = tu.UnmarshalText(text)
	}
	if err != nil {
		return reflect.Value{}, err
	}
	setTitle(v.Elem(), strings.TrimSuffix(name, filepath.Ext(name)))
	if s.specType.Kind() != reflect.Pointer {
		return v.Elem(), nil
	}
	return v, nil
}

// setTitle gives a spec that embeds jobserver.TaskSpec the title when it has none.
func setTitle(v reflect.Value, title string) {
	f := v.FieldByName("TaskSpec")
	if !f.IsValid() || f.Type() != reflect.TypeFor[jobserver.TaskSpec]() {
		return
	}
	if t := f.FieldByName("Title"); t.String() == "" {
		t.SetString(title)
	}
}

// quarantine renames a file that does not decode to name.corrupt, with the reason in name.corrupt.error.
func (s *Spool) quarantine(e entry, cause error) {
	path := filepath.Join(s.dir, e.name)
	bad := path + corruptSuffix
	reason := bad + errorSuffix
	if err := os.WriteFile(reason, []byte(cause.Error()+"\n"), 0o644); err != nil {
		s.markStuck(e, fmt.Sprintf("spool: %s does not decode (%v), and the reason cannot be written: %v; the file stays and is skipped until it changes", e.name, cause, err))
		return
	}
	if err := os.Rename(path, bad); err != nil {
		os.Remove(reason)
		s.markStuck(e, fmt.Sprintf("spool: %s does not decode (%v), and the quarantine failed: %v; the file stays and is skipped until it changes", e.name, cause, err))
		return
	}
	s.logf("spool: %s does not decode: %v; it is now %s", e.name, cause, filepath.Base(bad))
}

// move moves a file into dir. With a cause, the reason is written first, so a failed file never appears without it.
func (s *Spool) move(e entry, dir string, cause error) {
	if err := s.rename(e.name, dir, cause); err != nil {
		s.markStuck(e, fmt.Sprintf("spool: %s: %v; the file stays and is skipped until it changes", e.name, err))
		return
	}
	if cause != nil {
		s.logf("spool: %s failed: %v", e.name, cause)
	}
}

// rename makes the destination directory and moves the file into it.
func (s *Spool) rename(name, dir string, cause error) error {
	dstDir := filepath.Join(s.dir, dir)
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return err
	}
	dst := filepath.Join(dstDir, name)
	reason := dst + errorSuffix
	if cause != nil {
		if err := os.WriteFile(reason, []byte(cause.Error()+"\n"), 0o644); err != nil {
			return err
		}
	}
	if err := os.Rename(filepath.Join(s.dir, name), dst); err != nil {
		if cause != nil {
			os.Remove(reason)
		}
		return err
	}
	if err := os.Remove(s.sidecar(name)); err != nil && !errors.Is(err, os.ErrNotExist) {
		s.logf("spool: %s: %v", name, err)
	}
	return nil
}

// markStuck logs why a file stays and skips that version of it until it changes.
func (s *Spool) markStuck(e entry, msg string) {
	s.mu.Lock()
	s.stuck[e.name] = e.mtime.UnixNano()
	s.mu.Unlock()
	s.logf("%s", msg)
}
