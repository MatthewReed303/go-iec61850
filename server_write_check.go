// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"strings"

	"github.com/otfabric/go-iec61850/internal/servermodel"
	"github.com/otfabric/go-mms"
)

// guardWrite is the store's write guard: the server's own refusal of a
// registered control's ctlModel, then check ([ServerOptions].WriteCheck)
// for a data attribute's write.
func (s *Server) guardWrite(check func(context.Context, DataWrite) error) func(context.Context, string, *mms.Value) error {
	return func(ctx context.Context, storeKey string, val *mms.Value) error {
		if err := s.guardControlWrite(ctx, storeKey, val); err != nil || check == nil {
			return err
		}
		w, ok := dataWrite(storeKey, val)
		if !ok {
			return nil
		}
		w.Conn = mms.ServerConnFromContext(ctx)
		return asWriteError(check(ctx, w), mms.DataAccessErrorObjectAccessDenied)
	}
}

// dataWrite is the DataWrite of a write of val under storeKey; ok is false
// for a write the server handles itself: a control service and the
// attributes of a report, log, setting group, GOOSE or SV control block.
func dataWrite(storeKey string, val *mms.Value) (DataWrite, bool) {
	ld, item, found := strings.Cut(storeKey, "/")
	if !found {
		return DataWrite{}, false
	}
	segs := strings.Split(item, "$")
	if len(segs) < 3 {
		return DataWrite{}, false
	}
	fc := FunctionalConstraint(segs[1])
	if serverOwnFC(fc) {
		return DataWrite{}, false
	}
	if _, ok := parseSGCBStoreKey(item); ok {
		return DataWrite{}, false
	}
	if _, _, ok := servermodel.ParseLCBItem(item); ok {
		return DataWrite{}, false
	}
	ref := ld + "/" + segs[0] + "." + strings.Join(segs[2:], ".")
	return DataWrite{StoreKey: storeKey, Reference: ref, FC: fc, Value: val}, true
}

// serverOwnFC tells the functional constraints whose writes the server
// handles itself: a control service and the control blocks.
func serverOwnFC(fc FunctionalConstraint) bool {
	switch fc {
	case FCCO, FCRP, FCBR, FCLG, FCGO, FCMS, FCUS:
		return true
	case FCST, FCMX, FCSP, FCSV, FCCF, FCDC, FCSG, FCSE, FCSR, FCOR, FCBL, FCEX:
		return false
	}
	return false
}
