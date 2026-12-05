// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/otfabric/go-mms"
)

// ErrCommandTerminationNegative is wrapped in the [ControlError] that
// [Client.OperateWait] returns when the server ends an accepted operate
// with a negative CommandTermination.
var ErrCommandTerminationNegative = errors.New("iec61850: negative command termination")

// CommandTermination is the outcome a server reports after it executed
// an operate of a control with enhanced security (IEC 61850-8-1,
// CommandTermination): an InformationReport of the Oper attribute,
// preceded by a LastApplError when the operation failed.
type CommandTermination struct {
	// Ref is the controlled object, as passed to [Client.OperateWait].
	Ref string

	// Oper is the Oper value the server reported.
	Oper *mms.Value

	// LastApplError is set for a negative termination.
	LastApplError *LastApplError
}

// Positive reports whether the operation completed successfully.
func (t *CommandTermination) Positive() bool { return t.LastApplError == nil }

// controlKey identifies a control object across its sub-attributes:
// the MMS domain and the item up to the data object, without the
// trailing Oper, SBOw, SBO or Cancel.
func controlKey(domain, item string) string {
	for _, sub := range []string{"$Oper", "$SBOw", "$SBO", "$Cancel"} {
		if strings.HasSuffix(item, sub) {
			item = strings.TrimSuffix(item, sub)
			break
		}
	}
	return domain + "/" + item
}

// controlKeyOf returns the key of a LastApplError's CntrlObj
// ("domain/item"), or "" when it is not of that form.
func controlKeyOf(cntrlObj string) string {
	domain, item, ok := strings.Cut(strings.TrimRight(cntrlObj, "\x00 "), "/")
	if !ok || domain == "" || item == "" {
		return ""
	}
	return controlKey(domain, item)
}

// lastApplErrorName is the VMD-specific variable of the LastApplError
// (IEC 61850-8-1 20.11).
var lastApplErrorName = mms.ObjectName{Scope: mms.ObjectScopeVMD, ItemID: "LastApplError"}

// takeLastApplError returns the LastApplError of the write of the control
// key with ctlNum among the reports already in w, without waiting: the
// server sent it before the negative response that has returned. Each
// decoded LastApplError is kept for ReadLastApplError; an undecodable one
// is logged here, on the caller's goroutine.
func (c *Client) takeLastApplError(w *mms.ReportWatch, key string, ctlNum uint8) *LastApplError {
	var found *LastApplError
	for {
		var report *mms.InformationReportIndication
		select {
		case r, ok := <-w.Reports():
			if !ok {
				return found
			}
			report = r
		default:
			if n := w.Dropped(); n > 0 {
				c.logger.Warn("iec61850: LastApplError reports lost by a full watch", "lost", n)
			}
			return found
		}
		if lae := c.lastApplErrorOf(report, key, ctlNum); lae != nil {
			found = lae
		}
	}
}

// lastApplErrorOf returns the LastApplError in report that answers the
// write of the control key with ctlNum, or nil. Every decoded
// LastApplError is kept for ReadLastApplError; an undecodable one is
// logged.
func (c *Client) lastApplErrorOf(report *mms.InformationReportIndication, key string, ctlNum uint8) *LastApplError {
	var found *LastApplError
	for i, v := range report.Variables {
		if v != lastApplErrorName || i >= len(report.Values) {
			continue
		}
		lae, err := decodeLastApplError(report.Values[i])
		if err != nil {
			c.logger.Warn("iec61850: undecodable LastApplError", "error", err)
			continue
		}
		members, _ := report.Values[i].Structure()
		laeKey := controlKeyOf(lae.CntrlObj)
		c.ctlMu.Lock()
		c.recordLastApplErrorLocked(laeKey, lae)
		c.ctlMu.Unlock()
		// IEC 61850-8-1 20.11 NOTE: the ctlNum lets the client match the
		// report with its write; the four-member layout has none, the
		// control then decides alone.
		if laeKey == key && (len(members) < 5 || lae.CtlNum == ctlNum) {
			found = lae
		}
	}
	return found
}

// controlDone returns the channel closed when the client closes.
func (c *Client) controlDone() <-chan struct{} {
	c.ctlMu.Lock()
	defer c.ctlMu.Unlock()
	if c.ctlDone == nil {
		c.ctlDone = make(chan struct{})
		if c.ctlClosed {
			close(c.ctlDone)
		}
	}
	return c.ctlDone
}

// closeControlWaiters ends every OperateWait in progress with
// [ErrClosed]; called when the client closes.
func (c *Client) closeControlWaiters() {
	c.ctlMu.Lock()
	defer c.ctlMu.Unlock()
	if c.ctlClosed {
		return
	}
	c.ctlClosed = true
	if c.ctlDone != nil {
		close(c.ctlDone)
	}
}

// handleControlReport handles the InformationReports of the control
// model (IEC 61850-8-1): a LastApplError alone, reported before the
// negative response to a control write, and a CommandTermination
// (the Oper attribute, preceded by a LastApplError when negative). It
// reports whether the indication was one of them.
func (c *Client) handleControlReport(report *mms.InformationReportIndication) bool {
	if report.ListName != nil || len(report.Variables) == 0 || len(report.Variables) != len(report.Values) {
		return false
	}
	var lae *LastApplError
	sawLAE, operIdx := false, -1
	for i, v := range report.Variables {
		switch {
		case v.Scope == mms.ObjectScopeVMD && v.ItemID == "LastApplError":
			sawLAE = true
			decoded, err := decodeLastApplError(report.Values[i])
			if err != nil {
				c.logger.Warn("iec61850: undecodable LastApplError", "error", err)
				continue
			}
			lae = decoded
		case v.Scope == mms.ObjectScopeDomain && strings.HasSuffix(string(v.ItemID), "$Oper"):
			operIdx = i
		}
	}
	if !sawLAE && operIdx < 0 {
		return false
	}

	// A report no write or OperateWait watched: kept for
	// ReadLastApplError. The Debug lines are written once ctlMu is
	// released: the application's slog.Handler never runs under it.
	c.ctlMu.Lock()
	if operIdx < 0 {
		c.recordLastApplErrorLocked(controlKeyOf(cntrlObjOf(lae)), lae)
		c.ctlMu.Unlock()
		c.logger.Debug("iec61850: LastApplError", "cntrlObj", cntrlObjOf(lae))
		return true
	}
	v := report.Variables[operIdx]
	key := controlKey(string(v.Domain), string(v.ItemID))
	if lae != nil {
		c.recordLastApplErrorLocked(key, lae)
	}
	c.ctlMu.Unlock()
	c.logger.Debug("iec61850: CommandTermination without a waiter", "oper", key)
	return true
}

// operCtlNum returns the ctlNum of a reported Oper structure: ctlVal,
// operTm when present (a UtcTime), origin (a structure), then ctlNum
// (IEC 61850-8-1 Table 85).
func operCtlNum(oper *mms.Value) (uint8, bool) {
	if oper == nil {
		return 0, false
	}
	members, ok := oper.Structure()
	if !ok || len(members) < 3 || slices.Contains(members, nil) {
		return 0, false
	}
	i := 1
	if members[i].Type() == mms.ValueTypeUTCTime {
		i++
	}
	if i+1 >= len(members) || members[i].Type() != mms.ValueTypeStructure || members[i+1].Type() != mms.ValueTypeUnsigned {
		return 0, false
	}
	u, ok := members[i+1].Uint64()
	if !ok || u > math.MaxUint8 {
		return 0, false
	}
	return uint8(u), true
}

func cntrlObjOf(e *LastApplError) string {
	if e == nil {
		return ""
	}
	return e.CntrlObj
}

// OperateWait operates a control with enhanced security
// ([CtlModelDirectEnhanced] or [CtlModelSBOEnhanced], after
// [Client.SelectWithValue]) and waits for its CommandTermination.
//
// A refused operate returns the [ControlError] of [Client.Operate],
// carrying the server's LastApplError when it sent one. A negative
// termination returns the termination and a [ControlError] wrapping
// [ErrCommandTerminationNegative] with the LastApplError's AddCause. The
// wait ends with ctx: servers send no CommandTermination for controls
// with normal security, so do not use OperateWait for them.
func (c *Client) OperateWait(ctx context.Context, ref Ref, params OperateParams) (*CommandTermination, error) {
	if err := c.checkOpen(); err != nil {
		return nil, err
	}
	if err := validateControlRef(ref); err != nil {
		return nil, err
	}
	domainID, itemID, err := c.refToMMS(controlSubRef(ref, "Oper"))
	if err != nil {
		return nil, &ControlError{Ref: ref.String(), Operation: "operate", Wrapped: err}
	}
	c.initReportDispatch()
	key := controlKey(string(domainID), string(itemID))
	// Fix the ctlNum now, so the termination can be matched to it.
	params.CtlNum = c.sequenceCtlNum(ref, params.CtlNum, params.CtlNumSet)
	params.CtlNumSet = true
	c.ctlMu.Lock()
	closed := c.ctlClosed
	c.markAddressedLocked(key)
	c.ctlMu.Unlock()
	if closed {
		return nil, ErrClosed
	}
	// The CommandTermination is an InformationReport of the Oper (IEC
	// 61850-8-1 20.9.2): a watch opened before the Operate receives it.
	w, err := c.mmsClient.WatchReports(mms.ReportWatchOptions{Variables: []mms.ObjectName{
		{Scope: mms.ObjectScopeDomain, Domain: domainID, ItemID: itemID},
	}})
	if err != nil {
		if errors.Is(err, mms.ErrClosed) {
			return nil, fmt.Errorf("%w: %w", ErrClosed, err)
		}
		return nil, err
	}
	defer w.Close()

	if err := c.Operate(ctx, ref, params); err != nil {
		return nil, err
	}
	return c.awaitTermination(ctx, w, c.controlDone(), key, ref.String(), params.CtlNum)
}

// awaitTermination waits in w for the CommandTermination of the operate
// of key with ctlNum, until ctx ends or done (the client's Close) is
// closed. The association's end closes w after the reports already in
// it.
func (c *Client) awaitTermination(ctx context.Context, w *mms.ReportWatch, done <-chan struct{}, key, ref string, ctlNum uint8) (*CommandTermination, error) {
	for {
		select {
		case report, ok := <-w.Reports():
			if !ok {
				return nil, fmt.Errorf("iec61850: operate %s: waiting for CommandTermination: %w", ref, ErrClosed)
			}
			t, ok := c.termination(report, key, ref, ctlNum)
			if !ok {
				continue
			}
			if !t.Positive() {
				return t, &ControlError{
					Ref:           ref,
					Operation:     "operate",
					AddCause:      t.LastApplError.AddCause,
					LastApplError: t.LastApplError,
					Wrapped:       ErrCommandTerminationNegative,
				}
			}
			c.logger.Debug("iec61850: command termination", "ref", ref)
			return t, nil
		case <-ctx.Done():
			return nil, fmt.Errorf("iec61850: operate %s: waiting for CommandTermination: %w", ref, ctx.Err())
		case <-done:
			return nil, ErrClosed
		}
	}
}

// termination builds the CommandTermination of the operate of key with
// ctlNum from a report of its Oper: the Oper alone (positive), or the
// LastApplError first (negative, IEC 61850-8-1 20.9.2.3). A report whose
// Oper carries another ctlNum ends another operate of the control: it
// reports false. A LastApplError is kept for ReadLastApplError.
func (c *Client) termination(report *mms.InformationReportIndication, key, ref string, ctlNum uint8) (*CommandTermination, bool) {
	if report.ListName != nil || len(report.Variables) != len(report.Values) {
		return nil, false
	}
	var lae *LastApplError
	sawLAE, operIdx := false, -1
	for i, v := range report.Variables {
		switch {
		case v == lastApplErrorName:
			sawLAE = true
			decoded, err := decodeLastApplError(report.Values[i])
			if err != nil {
				c.logger.Warn("iec61850: undecodable LastApplError", "error", err)
				continue
			}
			lae = decoded
		case v.Scope == mms.ObjectScopeDomain && controlKey(string(v.Domain), string(v.ItemID)) == key:
			operIdx = i
		}
	}
	if operIdx < 0 {
		return nil, false
	}
	if n, ok := operCtlNum(report.Values[operIdx]); ok && n != ctlNum {
		return nil, false
	}
	if sawLAE && lae == nil {
		// Negative, but the LastApplError could not be decoded.
		lae = &LastApplError{CntrlObj: key}
	}
	if lae != nil {
		c.ctlMu.Lock()
		c.recordLastApplErrorLocked(key, lae)
		c.ctlMu.Unlock()
	}
	return &CommandTermination{Ref: ref, Oper: report.Values[operIdx], LastApplError: lae}, true
}
