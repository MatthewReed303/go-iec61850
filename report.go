// SPDX-License-Identifier: MIT

package iec61850

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"path"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-mms"

	"github.com/otfabric/go-iec61850/internal/panicval"
)

// --- Report field masks and trigger options ---

// OptFlds represents the optional fields bit mask of a report control
// block. Each bit controls whether the corresponding field is included
// in generated reports.
type OptFlds uint16

// Optional field flags for [OptFlds].
const (
	OptFldSeqNum       OptFlds = 1 << 0 // Sequence number
	OptFldTimeStamp    OptFlds = 1 << 1 // Report timestamp
	OptFldReasonCode   OptFlds = 1 << 2 // Inclusion reason per member
	OptFldDataSet      OptFlds = 1 << 3 // Dataset reference
	OptFldDataRef      OptFlds = 1 << 4 // Data references
	OptFldBufOvfl      OptFlds = 1 << 5 // Buffer overflow flag
	OptFldEntryID      OptFlds = 1 << 6 // Entry ID (BRCB)
	OptFldConfRev      OptFlds = 1 << 7 // Configuration revision
	OptFldSegmentation OptFlds = 1 << 8 // Segmentation info
)

// Has reports whether the specified optional field flag is set.
func (o OptFlds) Has(flag OptFlds) bool { return o&flag != 0 }

// String returns a comma-separated list of set optional field names.
func (o OptFlds) String() string {
	var parts []string
	flags := []struct {
		f    OptFlds
		name string
	}{
		{OptFldSeqNum, "seq-num"},
		{OptFldTimeStamp, "timestamp"},
		{OptFldReasonCode, "reason-code"},
		{OptFldDataSet, "data-set"},
		{OptFldDataRef, "data-ref"},
		{OptFldBufOvfl, "buf-ovfl"},
		{OptFldEntryID, "entry-id"},
		{OptFldConfRev, "conf-rev"},
		{OptFldSegmentation, "segmentation"},
	}
	for _, fl := range flags {
		if o.Has(fl.f) {
			parts = append(parts, fl.name)
		}
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, ",")
}

// TrgOps represents the trigger options bit mask of a report control
// block.
type TrgOps uint8

// Trigger option flags for [TrgOps].
const (
	TrgOpDataChanged    TrgOps = 1 << 0 // Data change
	TrgOpQualityChanged TrgOps = 1 << 1 // Quality change
	TrgOpDataUpdate     TrgOps = 1 << 2 // Data update
	TrgOpIntegrity      TrgOps = 1 << 3 // Integrity period
	TrgOpGI             TrgOps = 1 << 4 // General interrogation
)

// Has reports whether the specified trigger option is set.
func (t TrgOps) Has(flag TrgOps) bool { return t&flag != 0 }

// String returns a comma-separated list of set trigger option names.
func (t TrgOps) String() string {
	var parts []string
	flags := []struct {
		f    TrgOps
		name string
	}{
		{TrgOpDataChanged, "data-changed"},
		{TrgOpQualityChanged, "quality-changed"},
		{TrgOpDataUpdate, "data-update"},
		{TrgOpIntegrity, "integrity"},
		{TrgOpGI, "GI"},
	}
	for _, fl := range flags {
		if t.Has(fl.f) {
			parts = append(parts, fl.name)
		}
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, ",")
}

// ReasonCode represents the reason for inclusion of a data set member
// in a report.
type ReasonCode uint8

// Reason code values for report member inclusion.
const (
	ReasonDataChanged    ReasonCode = 1 << 0 // Included due to data change
	ReasonQualityChanged ReasonCode = 1 << 1 // Included due to quality change
	ReasonDataUpdate     ReasonCode = 1 << 2 // Included due to data update
	ReasonIntegrity      ReasonCode = 1 << 3 // Included due to integrity scan
	ReasonGI             ReasonCode = 1 << 4 // Included due to GI
	// ReasonApplicationTrigger is bit 6 of the IEC 61850-8-1 §8.1.3.10
	// ExtendedTriggerConditions (application-trigger).
	ReasonApplicationTrigger ReasonCode = 1 << 5
)

// String returns a comma-separated list of set reason flags, matching
// the multi-bit style used by [OptFlds.String] and [TrgOps.String].
func (r ReasonCode) String() string {
	if r == 0 {
		return "not-included"
	}
	var parts []string
	flags := []struct {
		f    ReasonCode
		name string
	}{
		{ReasonDataChanged, "data-change"},
		{ReasonQualityChanged, "quality-change"},
		{ReasonDataUpdate, "data-update"},
		{ReasonIntegrity, "integrity"},
		{ReasonGI, "GI"},
		{ReasonApplicationTrigger, "application-trigger"},
	}
	for _, fl := range flags {
		if r&fl.f != 0 {
			parts = append(parts, fl.name)
		}
	}
	if len(parts) == 0 {
		return fmt.Sprintf("reason(%d)", r)
	}
	return strings.Join(parts, ",")
}

// --- Report Control Block ---

// RCBType distinguishes buffered from unbuffered report control blocks.
type RCBType int

const (
	// RCBBuffered is a buffered report control block (BRCB, FC=BR).
	RCBBuffered RCBType = iota
	// RCBUnbuffered is an unbuffered report control block (URCB, FC=RP).
	RCBUnbuffered
)

// String returns "BRCB" or "URCB".
func (t RCBType) String() string {
	if t == RCBBuffered {
		return "BRCB"
	}
	return "URCB"
}

// FC returns the functional constraint for this RCB type.
func (t RCBType) FC() FunctionalConstraint {
	if t == RCBBuffered {
		return FCBR
	}
	return FCRP
}

// ReportControlBlock holds the decoded attributes of a report control
// block read from a server.
type ReportControlBlock struct {
	// Reference is a display-only pseudo-reference derived from the
	// MMS item ID by replacing '$' with '.' (e.g. "LD/LLN0.BR.brcb01").
	// This is not a proper IEC 61850 object reference because BR/RP
	// is a functional constraint, not a path component. Use the LD
	// and MMS item ID from the original [Client.GetReportControlBlock]
	// call for programmatic access.
	Reference string

	// Type is BRCB or URCB.
	Type RCBType

	// RptID is the report identifier.
	RptID string

	// RptEna indicates whether the report is enabled.
	RptEna bool

	// DatSet is the data set reference.
	DatSet string

	// ConfRev is the configuration revision number.
	ConfRev uint32

	// OptFlds is the optional fields bit mask.
	OptFlds OptFlds

	// BufTm is the buffer time in milliseconds.
	BufTm uint32

	// SqNum is the current sequence number.
	SqNum uint32

	// TrgOps is the trigger options bit mask.
	TrgOps TrgOps

	// IntgPd is the integrity period in milliseconds.
	IntgPd uint32

	// GI indicates a general interrogation request.
	GI bool

	// Resv is the reservation flag (URCB only).
	Resv bool

	// ResvTms is the reservation time in seconds (BRCB only, optional;
	// IEC 61850-7-2 §17.2.2.17: -1 reserved by configuration, 0 not
	// reserved).
	ResvTms int32

	// EntryID is the entry identifier (BRCB only).
	EntryID []byte

	// PurgeBuf indicates a purge buffer request (BRCB only).
	PurgeBuf bool

	// Owner is the client owner identifier (optional, edition 2+).
	Owner []byte
}

// RCB attribute names as they appear in MMS item IDs.
const (
	rcbAttrRptID    = "RptID"
	rcbAttrRptEna   = "RptEna"
	rcbAttrDatSet   = "DatSet"
	rcbAttrConfRev  = "ConfRev"
	rcbAttrOptFlds  = "OptFlds"
	rcbAttrBufTm    = "BufTm"
	rcbAttrSqNum    = "SqNum"
	rcbAttrTrgOps   = "TrgOps"
	rcbAttrIntgPd   = "IntgPd"
	rcbAttrGI       = "GI"
	rcbAttrResv     = "Resv"
	rcbAttrResvTms  = "ResvTms"
	rcbAttrEntryID  = "EntryID"
	rcbAttrPurgeBuf = "PurgeBuf"
	rcbAttrOwner    = "Owner"
)

// ListReports returns the names of all report control blocks in the
// specified logical device.
//
// Discovery is by MMS item-name pattern: an item ID with exactly three
// '$'-separated segments where the second segment is "BR" or "RP" is
// treated as a RCB. This is a heuristic — it does not perform semantic
// verification (e.g., reading RCB attributes) to confirm the variable
// is actually a report control block.
//
// When [StrictnessOptions.VerifyReportCandidates] is true, each
// candidate is read from the server and decoded; items that fail to
// decode as a valid RCB structure are excluded. This is equivalent to
// calling [Client.ListReportsVerified].
//
// The results include both buffered (BRCB, FC=BR) and unbuffered
// (URCB, FC=RP) report control blocks. Each returned name is an MMS
// item ID like "LLN0$BR$brcbName01" or "LLN0$RP$urcbName01".
//
// Results are sorted alphabetically by name for deterministic output.
func (c *Client) ListReports(ctx context.Context, ld string) ([]string, error) {
	rcbs, err := c.listReportCandidates(ctx, ld)
	if err != nil {
		return nil, err
	}

	if c.opts.Strictness.VerifyReportCandidates && len(rcbs) > 0 {
		rcbs = c.verifyReportCandidates(ctx, ld, rcbs)
	}

	sort.Strings(rcbs)
	c.logger.Debug("iec61850: list reports", "ld", ld, "count", len(rcbs))
	return rcbs, nil
}

// listReportCandidates returns heuristic RCB names without verification.
func (c *Client) listReportCandidates(ctx context.Context, ld string) ([]string, error) {
	if err := c.checkOpen(); err != nil {
		return nil, err
	}
	if ld == "" {
		return nil, fmt.Errorf("iec61850: list reports: %w: empty logical device name", ErrInvalidArgument)
	}

	allNames, err := c.mmsClient.GetNameListAll(ctx, mms.NameListRequest{
		ObjectClass: mms.ObjectClassNamedVariable,
		Scope:       mms.ObjectScopeDomain,
		DomainID:    c.ldDomain(ld),
	})
	if err != nil {
		return nil, fmt.Errorf("iec61850: list reports for %q: %w", ld, err)
	}

	var rcbs []string
	for _, name := range allNames {
		if isRCBItemID(name) {
			rcbs = append(rcbs, name)
		}
	}
	return rcbs, nil
}

// verifyReportCandidates reads each candidate from the server and
// returns only those that decode as valid RCB structures.
func (c *Client) verifyReportCandidates(ctx context.Context, ld string, candidates []string) []string {
	verified := make([]string, 0, len(candidates))
	for _, rcbItemID := range candidates {
		if _, readErr := c.GetReportControlBlock(ctx, ld, rcbItemID); readErr != nil {
			c.logger.Debug("iec61850: report candidate failed verification",
				"ld", ld, "rcb", rcbItemID, "error", readErr)
			continue
		}
		verified = append(verified, rcbItemID)
	}
	return verified
}

// isRCBItemID returns true if the MMS item ID matches the heuristic
// IEC 61850 RCB naming pattern (exactly LN$BR$name or LN$RP$name,
// 3 '$'-separated segments).
func isRCBItemID(itemID string) bool {
	parts := strings.Split(itemID, "$")
	if len(parts) != 3 {
		return false
	}
	return parts[1] == "BR" || parts[1] == "RP"
}

// ListReportsVerified returns verified report control block names by
// reading each heuristic candidate from the server and confirming it
// decodes as a valid RCB structure. This is slower than [ListReports]
// (one MMS read per candidate) but eliminates false positives from
// naming collisions.
//
// Candidates that fail to read or decode are silently excluded from
// the result and logged at Debug level.
func (c *Client) ListReportsVerified(ctx context.Context, ld string) ([]string, error) {
	candidates, err := c.listReportCandidates(ctx, ld)
	if err != nil {
		return nil, err
	}

	verified := c.verifyReportCandidates(ctx, ld, candidates)
	c.logger.Debug("iec61850: list reports verified", "ld", ld,
		"candidates", len(candidates), "verified", len(verified))
	return verified, nil
}

// rcbTypeFromItemID determines the RCB type from an MMS item ID.
func rcbTypeFromItemID(itemID string) RCBType {
	parts := strings.SplitN(itemID, "$", 3)
	if len(parts) >= 2 && parts[1] == "BR" {
		return RCBBuffered
	}
	return RCBUnbuffered
}

// GetReportControlBlock reads all attributes of a report control block
// from the server.
//
// The ld parameter is the logical device (MMS domain) and rcbItemID is
// the RCB's MMS item ID (e.g. "LLN0$BR$brcb01" or "LLN0$RP$urcb01").
func (c *Client) GetReportControlBlock(ctx context.Context, ld, rcbItemID string) (*ReportControlBlock, error) {
	if err := c.checkOpen(); err != nil {
		return nil, err
	}
	if ld == "" {
		return nil, fmt.Errorf("iec61850: get RCB: %w: empty logical device name", ErrInvalidArgument)
	}
	if rcbItemID == "" {
		return nil, fmt.Errorf("iec61850: get RCB: %w: empty RCB item ID", ErrInvalidArgument)
	}

	result, err := c.mmsClient.Read(ctx, mms.ReadRequest{
		DomainID: c.ldDomain(ld),
		ItemID:   mms.ItemID(rcbItemID),
	})
	if err != nil {
		return nil, fmt.Errorf("iec61850: get RCB %s/%s: %w", ld, rcbItemID, err)
	}

	if result == nil || result.Value == nil {
		return nil, fmt.Errorf("iec61850: get RCB %s/%s: missing value in response", ld, rcbItemID)
	}

	rcbType := rcbTypeFromItemID(rcbItemID)
	rcb, err := decodeRCB(ld, rcbItemID, rcbType, result.Value)
	if err != nil {
		return nil, fmt.Errorf("iec61850: get RCB %s/%s: %w", ld, rcbItemID, err)
	}

	c.logger.Debug("iec61850: get RCB", "ref", rcb.Reference, "type", rcb.Type)
	return rcb, nil
}

const (
	minBRCBElements = 13 // RptID..GI + PurgeBuf + EntryID + TimeOfEntry
	minURCBElements = 11 // RptID..GI + Resv
)

// decodeRCB decodes a ReportControlBlock from an MMS structure value.
// decodeRCB decodes an MMS structure into a [ReportControlBlock].
//
// The decoder assumes fixed positional field ordering as defined by
// IEC 61850-8-1:
//   - URCB: RptID, RptEna, Resv, DatSet, ConfRev, OptFlds, BufTm, SqNum, TrgOps, IntgPd, GI
//   - BRCB: RptID, RptEna, DatSet, ConfRev, OptFlds, BufTm, SqNum, TrgOps, IntgPd, GI, PurgeBuf, EntryID, TimeOfEntry
//
// Note that URCB places Resv at position 2 (after RptEna, before DatSet).
func decodeRCB(ld, rcbItemID string, rcbType RCBType, v *mms.Value) (*ReportControlBlock, error) {
	elems, ok := v.Structure()
	if !ok {
		return nil, &ReportError{
			RCBRef:  ld + "/" + rcbItemID,
			Message: fmt.Sprintf("expected structure, got %v", v.Type()),
		}
	}

	minElems := minURCBElements
	if rcbType == RCBBuffered {
		minElems = minBRCBElements
	}
	if len(elems) < minElems {
		return nil, &ReportError{
			RCBRef:  ld + "/" + rcbItemID,
			Message: fmt.Sprintf("%s structure too short: got %d elements, need at least %d", rcbType, len(elems), minElems),
		}
	}

	rcbRef := ld + "/" + strings.ReplaceAll(rcbItemID, "$", ".")

	rcb := &ReportControlBlock{
		Reference: rcbRef,
		Type:      rcbType,
	}

	idx := 0
	get := func() *mms.Value {
		if idx < len(elems) {
			val := elems[idx]
			idx++
			return val
		}
		return nil
	}

	mustString := func(name string) (string, error) {
		val := get()
		if val == nil {
			return "", &ReportError{RCBRef: rcbRef, Message: fmt.Sprintf("missing required field %s", name)}
		}
		s, ok := val.VisibleString()
		if !ok {
			return "", &ReportError{RCBRef: rcbRef, Message: fmt.Sprintf("required field %s: expected VisibleString, got %v", name, val.Type())}
		}
		return s, nil
	}
	mustBool := func(name string) (bool, error) {
		val := get()
		if val == nil {
			return false, &ReportError{RCBRef: rcbRef, Message: fmt.Sprintf("missing required field %s", name)}
		}
		b, ok := val.Bool()
		if !ok {
			return false, &ReportError{RCBRef: rcbRef, Message: fmt.Sprintf("required field %s: expected Boolean, got %v", name, val.Type())}
		}
		return b, nil
	}
	mustUint32 := func(name string) (uint32, error) {
		val := get()
		if val == nil {
			return 0, &ReportError{RCBRef: rcbRef, Message: fmt.Sprintf("missing required field %s", name)}
		}
		u, ok := val.Uint32()
		if !ok {
			return 0, &ReportError{RCBRef: rcbRef, Message: fmt.Sprintf("required field %s: expected Unsigned, got %v", name, val.Type())}
		}
		return u, nil
	}

	var err error
	if rcb.RptID, err = mustString("RptID"); err != nil {
		return nil, err
	}
	if rcb.RptEna, err = mustBool("RptEna"); err != nil {
		return nil, err
	}
	// IEC 61850-8-1: URCB has Resv immediately after RptEna (position 2),
	// BRCB does not have Resv in this position.
	if rcbType == RCBUnbuffered {
		if val := get(); val != nil {
			if b, ok := val.Bool(); ok {
				rcb.Resv = b
			}
		}
	}
	if rcb.DatSet, err = mustString("DatSet"); err != nil {
		return nil, err
	}
	if rcb.ConfRev, err = mustUint32("ConfRev"); err != nil {
		return nil, err
	}
	{
		val := get()
		if val == nil {
			return nil, &ReportError{RCBRef: rcbRef, Message: "missing required field OptFlds"}
		}
		o, err := decodeOptFldsStrict(val)
		if err != nil {
			return nil, &ReportError{RCBRef: rcbRef, Message: fmt.Sprintf("required field OptFlds: %v", err)}
		}
		rcb.OptFlds = o
	}
	if val := get(); val != nil {
		if u, ok := val.Uint32(); ok {
			rcb.BufTm = u
		}
	}
	if val := get(); val != nil {
		if u, ok := val.Uint32(); ok {
			rcb.SqNum = u
		}
	}
	{
		val := get()
		if val == nil {
			return nil, &ReportError{RCBRef: rcbRef, Message: "missing required field TrgOps"}
		}
		t, err := decodeTrgOpsStrict(val)
		if err != nil {
			return nil, &ReportError{RCBRef: rcbRef, Message: fmt.Sprintf("required field TrgOps: %v", err)}
		}
		rcb.TrgOps = t
	}
	if val := get(); val != nil {
		if u, ok := val.Uint32(); ok {
			rcb.IntgPd = u
		}
	}
	if val := get(); val != nil {
		if b, ok := val.Bool(); ok {
			rcb.GI = b
		}
	}

	if rcbType == RCBBuffered {
		if val := get(); val != nil {
			if b, ok := val.Bool(); ok {
				rcb.PurgeBuf = b
			}
		}
		if val := get(); val != nil {
			if bs, ok := val.OctetString(); ok {
				rcb.EntryID = append([]byte(nil), bs...)
			}
		}
		// TimeOfEntry skipped (binary time, not always present)
		_ = get()
	}

	// The optional trailing components are ResvTms (BRCB only; INT16 in
	// IEC 61850-7-2 Table 37, Unsigned in IEC 61850-8-1 Table 61) and
	// Owner (OCTET STRING, 8-1 §17.1.2). Either may be absent, so they
	// are told apart by type rather than by position.
	for idx < len(elems) {
		val := get()
		if val == nil {
			continue
		}
		switch val.Type() {
		case mms.ValueTypeInteger:
			if i, ok := val.Int32(); ok && rcbType == RCBBuffered {
				rcb.ResvTms = i
			}
		case mms.ValueTypeUnsigned:
			if u, ok := val.Uint32(); ok && rcbType == RCBBuffered && u <= math.MaxInt32 {
				rcb.ResvTms = int32(u)
			}
		case mms.ValueTypeOctetString:
			if bs, ok := val.OctetString(); ok {
				rcb.Owner = append([]byte(nil), bs...)
			}
		default:
			// Not a ResvTms or Owner component: ignored.
		}
	}

	return rcb, nil
}

// decodeOptFlds decodes OptFlds from an MMS bit string value.
func decodeOptFlds(v *mms.Value) OptFlds {
	o, _ := decodeOptFldsStrict(v)
	return o
}

func decodeOptFldsStrict(v *mms.Value) (OptFlds, error) {
	data, ok := v.BitString()
	if !ok {
		return 0, fmt.Errorf("expected BitString, got %v", v.Type())
	}
	if len(data) < 2 {
		return 0, fmt.Errorf("BitString too short (%d bytes, need 2)", len(data))
	}
	if bl, ok := v.BitStringLength(); ok && bl < 10 {
		return 0, fmt.Errorf("OptFlds BitString too short (%d bits, need 10)", bl)
	}
	var o uint16
	// IEC 61850: bit 0 is reserved; bits 1-9 map to internal bits 0-8.
	for wireBit := 1; wireBit <= 9; wireBit++ {
		byteIdx := wireBit / 8
		bitInByte := uint(7 - (wireBit % 8))
		if data[byteIdx]&(1<<bitInByte) != 0 {
			o |= 1 << uint(wireBit-1)
		}
	}
	return OptFlds(o), nil
}

// decodeTrgOps decodes TrgOps from an MMS bit string value.
func decodeTrgOps(v *mms.Value) TrgOps {
	t, _ := decodeTrgOpsStrict(v)
	return t
}

func decodeTrgOpsStrict(v *mms.Value) (TrgOps, error) {
	data, ok := v.BitString()
	if !ok {
		return 0, fmt.Errorf("expected BitString, got %v", v.Type())
	}
	if len(data) == 0 {
		return 0, fmt.Errorf("BitString is empty")
	}
	if bl, ok := v.BitStringLength(); ok && bl < 6 {
		return 0, fmt.Errorf("TrgOps BitString too short (%d bits, need 6)", bl)
	}
	var t uint8
	for bit := range 6 {
		byteIdx := bit / 8
		if byteIdx >= len(data) {
			break
		}
		bitInByte := uint(7 - (bit % 8))
		if data[byteIdx]&(1<<bitInByte) != 0 {
			t |= 1 << uint(bit)
		}
	}
	// IEC 61850 TrgOps bit 0 is reserved (always 0). The MMS encoding
	// starts at bit 0, so the logical trigger bits (dchg, qchg, dupd,
	// integrity, gi) occupy bit positions 1–5. The >> 1 shifts them
	// down so the Go TrgOps constants start at bit 0.
	return TrgOps(t >> 1), nil
}

// encodeOptFlds encodes OptFlds to an MMS bit string value.
//
// IEC 61850 OptFlds BIT STRING (10 bits, big-endian):
//
//	bit 0: reserved (always 0)
//	bit 1: sequence-number      → OptFldSeqNum      (internal bit 0)
//	bit 2: report-time-stamp    → OptFldTimeStamp   (internal bit 1)
//	bit 3: reason-for-inclusion → OptFldReasonCode  (internal bit 2)
//	bit 4: data-set-name        → OptFldDataSet     (internal bit 3)
//	bit 5: data-reference       → OptFldDataRef     (internal bit 4)
//	bit 6: buffer-overflow      → OptFldBufOvfl     (internal bit 5)
//	bit 7: entry-id             → OptFldEntryID     (internal bit 6)
//	bit 8: conf-revision        → OptFldConfRev     (internal bit 7)
//	bit 9: segmentation         → OptFldSegmentation (internal bit 8)
func encodeOptFlds(o OptFlds) *mms.Value {
	data := make([]byte, 2)
	for internalBit := range 9 {
		if o&OptFlds(1<<uint(internalBit)) != 0 {
			wireBit := internalBit + 1 // IEC 61850 bit 0 is reserved
			byteIdx := wireBit / 8
			bitInByte := uint(7 - (wireBit % 8))
			data[byteIdx] |= 1 << bitInByte
		}
	}
	return mms.NewBitStringWithLength(data, 10)
}

// encodeTrgOps encodes TrgOps to an MMS bit string value.
func encodeTrgOps(t TrgOps) *mms.Value {
	data := make([]byte, 1)
	shifted := uint8(t) << 1
	for bit := range 6 {
		if shifted&(1<<uint(bit)) != 0 {
			bitInByte := uint(7 - (bit % 8))
			data[0] |= 1 << bitInByte
		}
	}
	return mms.NewBitStringWithLength(data, 6)
}

// --- RCB write operations ---

// RCBFieldMask specifies which RCB fields to write in a
// [Client.SetReportControlBlock] call. Only fields with the
// corresponding mask bit set are written to the server.
type RCBFieldMask uint32

// RCB field mask constants for [RCBUpdate].
const (
	RCBFieldRptID    RCBFieldMask = 1 << 0  // Write RptID
	RCBFieldRptEna   RCBFieldMask = 1 << 1  // Write RptEna
	RCBFieldDatSet   RCBFieldMask = 1 << 2  // Write DatSet
	RCBFieldOptFlds  RCBFieldMask = 1 << 3  // Write OptFlds
	RCBFieldBufTm    RCBFieldMask = 1 << 4  // Write BufTm
	RCBFieldTrgOps   RCBFieldMask = 1 << 5  // Write TrgOps
	RCBFieldIntgPd   RCBFieldMask = 1 << 6  // Write IntgPd
	RCBFieldGI       RCBFieldMask = 1 << 7  // Write GI
	RCBFieldResv     RCBFieldMask = 1 << 8  // Write Resv (URCB)
	RCBFieldPurgeBuf RCBFieldMask = 1 << 9  // Write PurgeBuf (BRCB)
	RCBFieldEntryID  RCBFieldMask = 1 << 10 // Write EntryID (BRCB)
	RCBFieldResvTms  RCBFieldMask = 1 << 11 // Write ResvTms (BRCB)
)

// RCBUpdate specifies the RCB fields to write and their new values.
type RCBUpdate struct {
	// Fields selects which attributes to write.
	Fields RCBFieldMask

	RptID    string
	RptEna   bool
	DatSet   string
	OptFlds  OptFlds
	BufTm    uint32
	TrgOps   TrgOps
	IntgPd   uint32
	GI       bool
	Resv     bool
	PurgeBuf bool
	EntryID  []byte
	ResvTms  int32
}

// SetReportControlBlock writes selected attributes of a report control
// block. Only fields specified by [RCBUpdate.Fields] are sent to the
// server.
//
// This mask-based approach prevents accidental partial writes that could
// leave the RCB in an inconsistent state.
func (c *Client) SetReportControlBlock(ctx context.Context, ld, rcbItemID string, update RCBUpdate) error {
	if err := c.checkOpen(); err != nil {
		return err
	}
	return c.setRCB(ctx, ld, rcbItemID, update)
}

// setRCB is [Client.SetReportControlBlock] without the check that the
// client is open: the remote cleanup of a subscription runs while the
// client is closing.
func (c *Client) setRCB(ctx context.Context, ld, rcbItemID string, update RCBUpdate) error {
	if ld == "" {
		return fmt.Errorf("iec61850: set RCB: %w: empty logical device name", ErrInvalidArgument)
	}
	if rcbItemID == "" {
		return fmt.Errorf("iec61850: set RCB: %w: empty RCB item ID", ErrInvalidArgument)
	}
	if update.Fields == 0 {
		return nil
	}

	type fieldWrite struct {
		component string
		value     *mms.Value
	}

	// Write order (IEC 61850-7-2 §17.2, IEC 61850-8-1 §17.1):
	//
	//  1. RptEna=FALSE: the configuration attributes, Resv, PurgeBuf and
	//     EntryID "May not be written when RptEna=TRUE" (8-1 Tables 61
	//     and 63; 7-2 Table 37 c1/c2).
	//  2. Resv, ResvTms: the reservation precedes the configuration, since
	//     a reserved control block accepts writes from its owner only
	//     (7-2 §17.2.1, §17.2.4.5).
	//  3. Configuration (RptID, DatSet, OptFlds, BufTm, TrgOps, IntgPd),
	//     then PurgeBuf and EntryID (resync, 7-2 Figure 24).
	//  4. RptEna=TRUE.
	//  5. GI last: a GI request on a disabled RCB is answered with
	//     GI.response– (7-2 §17.2.2.13 Figure 28 "NO GI ALLOWED").
	var writes []fieldWrite

	if update.Fields&RCBFieldRptEna != 0 && !update.RptEna {
		writes = append(writes, fieldWrite{rcbAttrRptEna, mms.NewBoolean(false)})
	}
	if update.Fields&RCBFieldResv != 0 {
		writes = append(writes, fieldWrite{rcbAttrResv, mms.NewBoolean(update.Resv)})
	}
	if update.Fields&RCBFieldResvTms != 0 {
		writes = append(writes, fieldWrite{rcbAttrResvTms, mms.NewInteger(int64(update.ResvTms))})
	}
	if update.Fields&RCBFieldRptID != 0 {
		writes = append(writes, fieldWrite{rcbAttrRptID, mms.NewVisibleString(update.RptID)})
	}
	if update.Fields&RCBFieldDatSet != 0 {
		writes = append(writes, fieldWrite{rcbAttrDatSet, mms.NewVisibleString(update.DatSet)})
	}
	if update.Fields&RCBFieldOptFlds != 0 {
		writes = append(writes, fieldWrite{rcbAttrOptFlds, encodeOptFlds(update.OptFlds)})
	}
	if update.Fields&RCBFieldBufTm != 0 {
		writes = append(writes, fieldWrite{rcbAttrBufTm, mms.NewUnsigned(uint64(update.BufTm))})
	}
	if update.Fields&RCBFieldTrgOps != 0 {
		writes = append(writes, fieldWrite{rcbAttrTrgOps, encodeTrgOps(update.TrgOps)})
	}
	if update.Fields&RCBFieldIntgPd != 0 {
		writes = append(writes, fieldWrite{rcbAttrIntgPd, mms.NewUnsigned(uint64(update.IntgPd))})
	}
	if update.Fields&RCBFieldPurgeBuf != 0 {
		writes = append(writes, fieldWrite{rcbAttrPurgeBuf, mms.NewBoolean(update.PurgeBuf)})
	}
	if update.Fields&RCBFieldEntryID != 0 {
		writes = append(writes, fieldWrite{rcbAttrEntryID, mms.NewOctetString(update.EntryID)})
	}
	if update.Fields&RCBFieldRptEna != 0 && update.RptEna {
		writes = append(writes, fieldWrite{rcbAttrRptEna, mms.NewBoolean(true)})
	}
	if update.Fields&RCBFieldGI != 0 {
		writes = append(writes, fieldWrite{rcbAttrGI, mms.NewBoolean(update.GI)})
	}

	for _, w := range writes {
		attrItemID := rcbItemID + "$" + w.component
		if _, err := c.mmsClient.Write(ctx, mms.WriteRequest{
			DomainID: c.ldDomain(ld),
			ItemID:   mms.ItemID(attrItemID),
			Value:    w.value,
		}); err != nil {
			return fmt.Errorf("iec61850: set RCB %s/%s.%s: %w", ld, rcbItemID, w.component, err)
		}
	}

	c.logger.Debug("iec61850: set RCB", "ld", ld, "rcb", rcbItemID, "fields", len(writes))
	return nil
}

// --- Report indication (incoming report) ---

// ReportIndication represents a decoded IEC 61850 report received
// from the server via an InformationReport.
type ReportIndication struct {
	// RptID is the report identifier.
	RptID string

	// OptFlds is the optional fields mask from this report.
	OptFlds OptFlds

	// SeqNum is the sequence number (present when OptFldSeqNum is set).
	SeqNum uint32

	// SubSeqNum is the sub-sequence number for segmented reports.
	SubSeqNum uint32

	// MoreSegments indicates additional report segments follow.
	MoreSegments bool

	// DatSet is the data set reference (present when OptFldDataSet is set).
	DatSet string

	// BufOvfl indicates buffer overflow (present when OptFldBufOvfl is set).
	BufOvfl bool

	// EntryID is the entry identifier (present when OptFldEntryID is set).
	EntryID []byte

	// ConfRev is the configuration revision (present when OptFldConfRev is set).
	ConfRev uint32

	// Timestamp is the report timestamp (present when OptFldTimeStamp
	// is set). Decoded from UTCTime or BinaryTime depending on the
	// server's encoding.
	Timestamp time.Time

	// Inclusion is a bitmask indicating which data set members are
	// included in this report.
	Inclusion []bool

	// DataReferences contains data references for included members
	// (present when OptFldDataRef is set).
	DataReferences []string

	// Values contains the values for included members, in order of
	// inclusion. Only entries where Inclusion[i] is true have values.
	Values []*Value

	// ReasonCodes contains the reason for inclusion for each included
	// member (present when OptFldReasonCode is set).
	ReasonCodes []ReasonCode

	// LostBefore is the number of reports of this subscription that the
	// client lost right before this one because the subscription's
	// queue ([SubscribeReportOptions.QueueSize]) was full (counted in
	// [ReportSubscriptionStats.ReportsDropped]). Zero when none was
	// lost. It is set by the client, not by the server: unlike BufOvfl,
	// which reports entries the server's buffer lost, it reports a loss
	// inside this process. See [OverflowPolicy] for the recovery.
	LostBefore uint64

	// ClientLostBefore is the number of reports that the client's MMS
	// report queue (go-mms [mms.DialOptions.ReportQueue]) lost since the
	// subscription's previous report, before they were decoded. The
	// queue does not know which report control block a lost report came
	// from, so every subscription of the client is told: some or none
	// of them may have been this subscription's. Zero when none was
	// lost.
	ClientLostBefore uint64
}

// clone returns a shallow copy of the ReportIndication with independent
// slices for Values, DataReferences, ReasonCodes, Inclusion, and EntryID.
// The Value pointers themselves are shared; this is sufficient to allow
// safe append/delete on the slices without affecting other subscribers.
func (ri *ReportIndication) clone() *ReportIndication {
	c := *ri
	if ri.EntryID != nil {
		c.EntryID = append([]byte(nil), ri.EntryID...)
	}
	if ri.Inclusion != nil {
		c.Inclusion = append([]bool(nil), ri.Inclusion...)
	}
	if ri.DataReferences != nil {
		c.DataReferences = append([]string(nil), ri.DataReferences...)
	}
	if ri.Values != nil {
		c.Values = append([]*Value(nil), ri.Values...)
	}
	if ri.ReasonCodes != nil {
		c.ReasonCodes = append([]ReasonCode(nil), ri.ReasonCodes...)
	}
	return &c
}

// decodeReportIndication decodes an IEC 61850 report from an MMS
// InformationReport's values. The values follow the standard report
// field order defined in IEC 61850-7-2. Optional fields that are
// present but fail type extraction are logged at debug level and
// treated as zero-valued rather than failing the entire decode. An
// inclusion bitmap with more members than the values that follow can hold
// is a *ReportError before any member list is sized.
func decodeReportIndication(values []*mms.Value, logger *slog.Logger) (*ReportIndication, error) {
	if len(values) == 0 {
		return nil, &ReportError{Message: "empty report values"}
	}

	ri := &ReportIndication{}
	idx := 0

	next := func() *mms.Value {
		if idx < len(values) {
			v := values[idx]
			idx++
			return v
		}
		return nil
	}

	// RptID (element 0)
	if v := next(); v != nil {
		if s, ok := v.VisibleString(); ok {
			ri.RptID = s
		}
	} else {
		return nil, &ReportError{Message: "missing RptID"}
	}

	// OptFlds (element 1)
	if v := next(); v != nil {
		ri.OptFlds = decodeOptFlds(v)
	} else {
		return nil, &ReportError{Message: "missing OptFlds"}
	}

	logFieldFail := func(field string, v *mms.Value) {
		if logger != nil {
			logger.Debug("iec61850: report field decode failed",
				"rptID", ri.RptID, "field", field, "type", v.Type())
		}
	}

	// Optional fields based on OptFlds, in standard order
	if ri.OptFlds.Has(OptFldSeqNum) {
		if v := next(); v != nil {
			if u, ok := v.Uint32(); ok {
				ri.SeqNum = u
			} else {
				logFieldFail("SeqNum", v)
			}
		}
	}

	if ri.OptFlds.Has(OptFldTimeStamp) {
		if v := next(); v != nil {
			if t, ok := v.UTCTime(); ok {
				ri.Timestamp = t
			} else if ms, ok := v.BinaryTime(); ok {
				ri.Timestamp = time.UnixMilli(ms)
			} else {
				logFieldFail("TimeStamp", v)
			}
		}
	}

	if ri.OptFlds.Has(OptFldDataSet) {
		if v := next(); v != nil {
			if s, ok := v.VisibleString(); ok {
				ri.DatSet = s
			} else {
				logFieldFail("DatSet", v)
			}
		}
	}

	if ri.OptFlds.Has(OptFldBufOvfl) {
		if v := next(); v != nil {
			if b, ok := v.Bool(); ok {
				ri.BufOvfl = b
			} else {
				logFieldFail("BufOvfl", v)
			}
		}
	}

	if ri.OptFlds.Has(OptFldEntryID) {
		if v := next(); v != nil {
			if bs, ok := v.OctetString(); ok {
				ri.EntryID = append([]byte(nil), bs...)
			} else {
				logFieldFail("EntryID", v)
			}
		}
	}

	if ri.OptFlds.Has(OptFldConfRev) {
		if v := next(); v != nil {
			if u, ok := v.Uint32(); ok {
				ri.ConfRev = u
			} else {
				logFieldFail("ConfRev", v)
			}
		}
	}

	if ri.OptFlds.Has(OptFldSegmentation) {
		if v := next(); v != nil {
			if u, ok := v.Uint32(); ok {
				ri.SubSeqNum = u
			}
		}
		if v := next(); v != nil {
			if b, ok := v.Bool(); ok {
				ri.MoreSegments = b
			}
		}
	}

	// Inclusion bitstring
	var inclusionCount int
	if v := next(); v != nil {
		data, ok := v.BitString()
		if ok {
			bitLen, _ := v.BitStringLength()
			if bitLen < 0 || bitLen > len(data)*8 {
				return nil, &ReportError{
					Message: fmt.Sprintf("inclusion bitmap announces %d bits in %d bytes", bitLen, len(data)),
				}
			}
			ri.Inclusion = make([]bool, bitLen)
			for i := range bitLen {
				bitInByte := uint(7 - (i % 8))
				ri.Inclusion[i] = data[i/8]&(1<<bitInByte) != 0
			}
			for _, inc := range ri.Inclusion {
				if inc {
					inclusionCount++
				}
			}
		}
	}
	if !membersFit(inclusionCount, len(values)-idx, ri.OptFlds) {
		return nil, &ReportError{
			Message: fmt.Sprintf("inclusion bitmap has %d members but %d values follow",
				inclusionCount, len(values)-idx),
		}
	}

	// Data references (if OptFldDataRef)
	if ri.OptFlds.Has(OptFldDataRef) {
		ri.DataReferences = make([]string, 0, inclusionCount)
		for i := 0; i < inclusionCount; i++ {
			if v := next(); v != nil {
				if s, ok := v.VisibleString(); ok {
					ri.DataReferences = append(ri.DataReferences, s)
				}
			}
		}
	}

	// Data values (one per included member)
	ri.Values = make([]*Value, 0, inclusionCount)
	for i := 0; i < inclusionCount; i++ {
		if v := next(); v != nil {
			ri.Values = append(ri.Values, NewValue(v))
		}
	}

	// Reason codes (if OptFldReasonCode)
	if ri.OptFlds.Has(OptFldReasonCode) {
		ri.ReasonCodes = make([]ReasonCode, 0, inclusionCount)
		for i := 0; i < inclusionCount; i++ {
			if v := next(); v != nil {
				ri.ReasonCodes = append(ri.ReasonCodes, decodeReasonCode(v))
			}
		}
	}

	if len(ri.Values) != inclusionCount {
		return nil, &ReportError{
			Message: fmt.Sprintf("inclusion bitmap has %d members but decoded %d values",
				inclusionCount, len(ri.Values)),
		}
	}
	if ri.OptFlds.Has(OptFldDataRef) && len(ri.DataReferences) != inclusionCount {
		return nil, &ReportError{
			Message: fmt.Sprintf("inclusion bitmap has %d members but decoded %d data references",
				inclusionCount, len(ri.DataReferences)),
		}
	}
	if ri.OptFlds.Has(OptFldReasonCode) && len(ri.ReasonCodes) != inclusionCount {
		return nil, &ReportError{
			Message: fmt.Sprintf("inclusion bitmap has %d members but decoded %d reason codes",
				inclusionCount, len(ri.ReasonCodes)),
		}
	}

	return ri, nil
}

// decodeReasonCode decodes a reason-for-inclusion bit string.
func decodeReasonCode(v *mms.Value) ReasonCode {
	data, ok := v.BitString()
	if !ok || len(data) == 0 {
		return 0
	}
	var r uint8
	for bit := range 7 {
		byteIdx := bit / 8
		if byteIdx >= len(data) {
			break
		}
		bitInByte := uint(7 - (bit % 8))
		if data[byteIdx]&(1<<bitInByte) != 0 {
			r |= 1 << uint(bit)
		}
	}
	// IEC 61850 ReasonCode bit 0 is reserved. The MMS bit string
	// encodes the logical reason bits (dchg, qchg, dupd, integrity,
	// gi, apptrigger) starting at position 1. The >> 1 normalises
	// them so the Go ReasonCode constants start at bit 0.
	return ReasonCode(r >> 1)
}

// --- GI and URCB operations ---

// TriggerGI triggers a General Interrogation on a report control block.
//
// For BRCBs, this writes GI=true to the RCB. The server responds by
// sending a report containing all data set members with reason=GI.
//
// For URCBs, the same mechanism applies but the RCB must be enabled
// and reserved (if applicable) first.
func (c *Client) TriggerGI(ctx context.Context, ld, rcbItemID string) error {
	return c.SetReportControlBlock(ctx, ld, rcbItemID, RCBUpdate{
		Fields: RCBFieldGI,
		GI:     true,
	})
}

// ReserveURCB reserves an unbuffered report control block for
// exclusive use by this client.
//
// Reservation is required before configuring or enabling a URCB.
// The reservation remains until explicitly released via
// [Client.ReleaseURCB] or the connection is closed.
func (c *Client) ReserveURCB(ctx context.Context, ld, rcbItemID string) error {
	return c.SetReportControlBlock(ctx, ld, rcbItemID, RCBUpdate{
		Fields: RCBFieldResv,
		Resv:   true,
	})
}

// ReleaseURCB releases a previously reserved unbuffered report
// control block.
//
// The caller should disable the report (RptEna=false) before
// releasing to avoid undefined behavior.
func (c *Client) ReleaseURCB(ctx context.Context, ld, rcbItemID string) error {
	return c.SetReportControlBlock(ctx, ld, rcbItemID, RCBUpdate{
		Fields: RCBFieldResv,
		Resv:   false,
	})
}

// --- Subscription engine ---

// OverflowPolicy controls what happens when a subscription's report
// channel is full.
//
// # URCB vs BRCB loss semantics
//
// For URCB (unbuffered) reports, report loss at the application queue
// level is expected and accepted — the server makes no durability promise.
// When [OverflowDropNewest], [OverflowDropOldest] or [OverflowCallback]
// loses a report, the next report the consumer receives says how many
// it lost ([ReportIndication.LostBefore]) and
// [ReportSubscriptionStats.ReportsDropped] counts them; the server is not
// told. Before v1.31.0 the loss was only counted.
//
// For BRCB (buffered) reports, application queue overflow is a different
// concern from the server-side BRCB buffer overflow:
//
//   - Server-side BRCB buffer overflow occurs when the in-memory buffer
//     (default: 1000 entries) is full, typically while no client has the
//     BRCB enabled (it buffers in every state, IEC 61850-7-2
//     §17.2.3.2.3.6). The server drops the oldest entry; when that entry
//     was not yet sent, the next delivered report has BufOvfl=true so the
//     client knows a gap exists (§17.2.3.2.2.8).
//
//   - Client-side application queue overflow (this type) occurs when the
//     client's in-process channel (QueueSize) fills up while reports are
//     being delivered. The chosen OverflowPolicy applies here; the server
//     is unaware of this loss.
//
//   - Before that, go-mms queues every report between the association's
//     reader and the client's dispatch (go-mms
//     [mms.DialOptions.ReportQueue], 1024 reports by default). When that
//     queue is full go-mms loses reports, by default the newest; the next
//     report each subscription receives says how many
//     ([ReportIndication.ClientLostBefore]), and go-mms counts them
//     ([mms.Client.ReportStats]). go-mms does not know which control
//     block a lost report belonged to.
//
// A loss of either kind is never silent, and neither is BufOvfl, which
// the server sets. A consumer that sees one recovers the same way: for a
// BRCB, resynchronise from the last EntryID it processed (disable, write
// EntryID, enable again, IEC 61850-7-2 §17.2.2.5) or, when the server refuses
// that EntryID, with a general interrogation ([Client.TriggerGI]); for
// a URCB, with a general interrogation. SqNum gaps show a loss too, but
// SqNum wraps and a subscription may match several control blocks, so
// LostBefore and ClientLostBefore are the indicators to act on.
//
// # Choosing a policy
//
//   - [OverflowDropNewest]: default. Losses are announced as above.
//   - [OverflowDropOldest]: prefer fresher data; older values are
//     discarded, and the report after them announces them.
//   - [OverflowBlock]: no loss in the subscription's channel. While the
//     channel is full it blocks go-mms's report delivery for every
//     subscription of the client, and go-mms's queue loses reports once
//     it is full: see below.
//   - [OverflowCallback]: custom handling (e.g., metrics, reconnect
//     trigger), then as OverflowDropNewest.
//
// # What OverflowBlock blocks
//
// Reports are dispatched on go-mms's report delivery goroutine. While an
// [OverflowBlock] subscription's channel is full, that goroutine waits for
// the consumer, so:
//
//   - no report of any subscription of this client is delivered;
//   - go-mms's report queue fills, and the reports that arrive after it
//     is full are lost (by default) and announced as ClientLostBefore:
//     OverflowBlock does not make delivery loss-free;
//   - the responses to confirmed requests are still read (with go-mms's
//     [mms.ReportWait] the reader waits at most its WaitTimeout).
//
// The wait ends when the consumer reads a report or when the subscription
// or the client is closed. Read the Reports channel of an OverflowBlock
// subscription promptly, from a goroutine of its own. Before v1.31.0
// (go-mms before v1.18.0) the dispatch ran on the goroutine that reads
// the association by default, so a full channel also held every
// confirmed request of the client.
type OverflowPolicy int

const (
	// OverflowDropNewest drops the incoming report when the channel
	// is full (default). A warning is logged, and the next report
	// delivered announces the loss ([ReportIndication.LostBefore]).
	OverflowDropNewest OverflowPolicy = iota

	// OverflowDropOldest discards the oldest buffered report to
	// make room for the new one, which announces the loss.
	OverflowDropOldest

	// OverflowBlock blocks the dispatcher until space is available.
	// The dispatcher is go-mms's report delivery goroutine, so this
	// holds the report delivery of every subscription of the client,
	// and go-mms's report queue loses reports once it is full (see "What
	// OverflowBlock blocks" on [OverflowPolicy]).
	OverflowBlock

	// OverflowCallback invokes the OnOverflow callback (if set)
	// and drops the report, which the next report delivered announces.
	// If no callback is set, behaves like [OverflowDropNewest].
	OverflowCallback
)

// ReportSubscription represents an active subscription to IEC 61850
// reports. Reports are delivered to the channel returned by [Reports].
//
// Call [ReportSubscription.Close] to unsubscribe and release resources.
// Close is idempotent and safe to call from any goroutine.
type ReportSubscription struct {
	mu           sync.Mutex
	closed       bool
	ch           chan *ReportIndication
	done         chan struct{}  // closed on Close; guards OverflowBlock send
	delivering   sync.WaitGroup // tracks in-flight OverflowBlock delivers
	cancelFn     func()
	client       *Client
	rptID        string
	matcher      *reportMatcher
	overflow     OverflowPolicy
	onOverflow   func(*ReportIndication)
	cloneReports bool

	// Lifecycle state for Close() cleanup. Set during SubscribeReport.
	didReserve  bool
	didEnable   bool
	lifecycleLD string
	lifecycleID string // RCB MMS item ID

	// Segmented report reassembly state. Protected by mu.
	// partials holds one partial report per RptID: a subscription whose
	// pattern matches several report control blocks may receive their
	// segments interleaved (each RCB has its own SqNum and SubSeqNum,
	// IEC 61850-7-2 clause 17.2.3.2.2.5), and the segments of one must
	// not end the partial report of another. segBytes is the estimated
	// size of all of them (segmentSize); segGen numbers the partial
	// reports, so that the timer of one that has ended does nothing.
	partials    map[string]*partialReport
	segBytes    int
	segGen      uint64
	segMaxBytes int           // budget of all partial reports; 0 = DefaultMaxSegmentBytes
	segTimeout  time.Duration // reassembly time limit; 0 = DefaultSegmentTimeout

	// pendingLogs holds the Warn lines taken while mu is held;
	// unlockAndLog writes them once mu is released, so the application's
	// slog.Handler never runs under mu. Protected by mu.
	pendingLogs []logLine

	// lost and clientLost are the losses the next report put in ch
	// announces (ReportIndication.LostBefore, ClientLostBefore).
	// Protected by mu.
	lost, clientLost uint64

	// Counters of Stats.
	reportsDropped     atomic.Uint64
	partialDropped     atomic.Uint64
	callbacksRecovered atomic.Uint64
}

// Defaults of the reassembly limits of segmented reports
// ([SubscribeReportOptions.MaxSegmentBytes],
// [SubscribeReportOptions.SegmentTimeout]).
const (
	// DefaultMaxSegmentBytes is the default budget of the segments of
	// the partial reports a subscription buffers: 64 MiB.
	DefaultMaxSegmentBytes = 64 << 20

	// DefaultSegmentTimeout is the default time from the first segment of
	// a report to its last: 60 seconds.
	DefaultSegmentTimeout = 60 * time.Second
)

// maxPartialReports bounds the partial reports, one per RptID, that a
// subscription buffers at a time; starting one more drops the oldest.
const maxPartialReports = 64

// partialReport is the segments received so far of one segmented report.
type partialReport struct {
	segs   []*ReportIndication
	seqNum uint32
	bytes  int // estimated size of segs (segmentSize)
	gen    uint64
	timer  *time.Timer // gives the partial report up after its time limit
}

// ReportSubscriptionStats counts what a [ReportSubscription] did not
// deliver. The counters only grow.
type ReportSubscriptionStats struct {
	// ReportsDropped counts the reports dropped because the Reports
	// channel was full: the incoming report with [OverflowDropNewest]
	// and [OverflowCallback], the oldest queued one with
	// [OverflowDropOldest]. [OverflowBlock] drops none.
	ReportsDropped uint64

	// PartialReportsDropped counts the segmented reports given up before
	// their last segment: beyond [SubscribeReportOptions.MaxSegmentBytes]
	// or [SubscribeReportOptions.SegmentTimeout], beyond 65536 segments,
	// or when a segment of another report arrived first.
	PartialReportsDropped uint64

	// CallbacksRecovered counts the calls of
	// [SubscribeReportOptions.OnOverflow] that did not return normally.
	CallbacksRecovered uint64
}

// Stats returns the counters of the subscription. It is safe to call from
// any goroutine, also after Close.
func (s *ReportSubscription) Stats() ReportSubscriptionStats {
	return ReportSubscriptionStats{
		ReportsDropped:        s.reportsDropped.Load(),
		PartialReportsDropped: s.partialDropped.Load(),
		CallbacksRecovered:    s.callbacksRecovered.Load(),
	}
}

// Reports returns a read-only channel that delivers decoded report
// indications. The channel is closed when the subscription is closed
// or the client connection is terminated.
func (s *ReportSubscription) Reports() <-chan *ReportIndication {
	return s.ch
}

// subscriptionCleanupTimeout bounds the remote cleanup of closing
// subscriptions (RptEna=false, release of the URCB reservation): the
// requests of one [ReportSubscription.Close], and of all subscriptions
// together in [Client.Close], which also ends at its context. When the
// server does not answer, Close returns after at most this long.
const subscriptionCleanupTimeout = 5 * time.Second

// Close terminates the report subscription. It is idempotent and safe
// to call from any goroutine.
//
// Close shuts the subscription down locally first: it is removed from the
// client's dispatch and the [Reports] channel is closed, so no further
// report is delivered. This part never waits for the peer.
//
// If the subscription was created with lifecycle options (AutoEnable,
// ReserveURCB), Close then performs best-effort remote cleanup: disable
// the RCB (RptEna=false), then release the URCB reservation. The cleanup
// is bounded: its requests are given up after 5 seconds in total, so
// Close returns also when the server does not answer.
// Remote cleanup errors are logged and never returned.
//
// A cleanup request given up stays outstanding on the association until
// the server answers it. When it is still unanswered
// MMSOptions.AbandonedRequestTimeout later (30 s by default, go-mms
// v1.24.0), the association ends, also that of an [mms.Client] given to
// [NewClient]: against a server that never answers, 35 s after Close
// began. See [mms.MMSOptions].
//
// Close may be called from [SubscribeReportOptions.OnOverflow]: the
// callback runs on go-mms's report delivery goroutine, not on the one
// that reads the answers of the peer. Before v1.31.0 (go-mms before
// v1.18.0) it ran on the reader by default, and such a Close returned
// only when the cleanup was given up.
func (s *ReportSubscription) Close() error {
	if !s.closeLocal() {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), subscriptionCleanupTimeout)
	defer cancel()
	s.remoteCleanup(ctx)
	return nil
}

// closeLocal is the local half of Close: it marks the subscription
// closed, removes it from the client's dispatch table, closes the Reports
// channel and ends the subscription's context. It sends nothing and does
// not wait for the peer. It reports whether this call closed the
// subscription (false when it was closed already).
func (s *ReportSubscription) closeLocal() bool {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	s.closed = true
	close(s.done)
	s.resetAllSegmentsLocked()
	s.mu.Unlock()

	// Unregister from the client dispatch table first (under client
	// lock) so no dispatcher goroutine can obtain this subscription
	// after this point.
	s.client.unregisterSubscription(s)

	// Wait for any in-flight OverflowBlock sends to exit the select
	// before closing the channel (done is closed, so they return).
	s.delivering.Wait()
	close(s.ch)

	if s.cancelFn != nil {
		s.cancelFn()
	}
	return true
}

// remoteCleanup performs best-effort remote RCB cleanup, bounded by ctx.
// Errors are logged and never propagated. It is called once, by the call
// that closed the subscription locally.
//
// When the parent client is closing, cleanup errors are expected (the
// connection may be gone) and are logged at Debug level rather than Warn
// to avoid noisy failure logs during normal shutdown.
func (s *ReportSubscription) remoteCleanup(ctx context.Context) {
	if s.lifecycleLD == "" || s.lifecycleID == "" {
		return
	}

	logLevel := slog.LevelWarn
	if s.client.isClosing() {
		logLevel = slog.LevelDebug
	}

	s.mu.Lock()
	didEnable := s.didEnable
	s.mu.Unlock()
	if didEnable {
		if err := s.client.setRCB(ctx, s.lifecycleLD, s.lifecycleID, RCBUpdate{
			Fields: RCBFieldRptEna,
			RptEna: false,
		}); err != nil {
			s.client.logger.Log(ctx, logLevel, "iec61850: subscription close: failed to disable RCB",
				"ld", s.lifecycleLD, "rcb", s.lifecycleID, "error", err)
		}
	}

	if s.didReserve {
		if err := s.client.setRCB(ctx, s.lifecycleLD, s.lifecycleID, RCBUpdate{
			Fields: RCBFieldResv,
			Resv:   false,
		}); err != nil {
			s.client.logger.Log(ctx, logLevel, "iec61850: subscription close: failed to release URCB",
				"ld", s.lifecycleLD, "rcb", s.lifecycleID, "error", err)
		}
	}
}

// RptMatchMode selects how incoming report IDs are matched against
// the subscription's RptID pattern.
type RptMatchMode int

const (
	// RptMatchExact matches the RptID exactly (default).
	RptMatchExact RptMatchMode = iota

	// RptMatchGlob uses [path.Match] glob semantics. '*' matches
	// any characters within a segment, '?' matches one character.
	RptMatchGlob
)

// SubscribeReportOptions configures a report subscription.
type SubscribeReportOptions struct {
	// QueueSize is the buffer size for the report channel. Defaults
	// to 64 if zero.
	QueueSize int

	// OverflowPolicy controls behavior when the channel is full.
	// Default is [OverflowDropNewest].
	OverflowPolicy OverflowPolicy

	// OnOverflow is called when a report is dropped due to overflow
	// (only used with [OverflowCallback]). Called from the dispatch
	// goroutine, go-mms's report delivery goroutine: a callback that
	// blocks holds the reports of every subscription of the client
	// queued behind it, and go-mms's report queue loses reports once it
	// is full (announced as [ReportIndication.ClientLostBefore]); the
	// responses to the client's requests are still read, so the
	// callback may issue requests on the client. Before v1.31.0 (go-mms
	// before v1.18.0) the dispatch goroutine was by default the one that
	// reads the association.
	//
	// The callback runs without the subscription's lock held. It may
	// call [ReportSubscription.Close] on its subscription: the
	// subscription is closed locally at once (see Close for a
	// subscription with lifecycle options). A callback that panics is
	// recovered, logged and counted in
	// [ReportSubscriptionStats.CallbacksRecovered], and delivery goes on.
	// A callback that calls runtime.Goexit is logged and counted too, but
	// it ends the goroutine it runs on: the delivery goroutine of go-mms's
	// report queue, which go-mms restarts after losing the report in
	// hand.
	OnOverflow func(*ReportIndication)

	// MatchMode selects how the RptID is matched. Default is exact.
	MatchMode RptMatchMode

	// CloneReports, when true, delivers a shallow copy of each
	// [ReportIndication] to this subscription instead of sharing
	// a pointer with other subscriptions. This allows safe mutation
	// of Values, DataReferences, and ReasonCodes slices without
	// affecting other subscribers.
	CloneReports bool

	// AutoEnable, when true, enables the RCB (RptEna=true) as part
	// of subscribing. Requires LD and RCBItemID to be set.
	AutoEnable bool

	// GIOnSubscribe, when true, triggers a General Interrogation
	// after enabling. Requires AutoEnable or that the RCB is
	// already enabled.
	GIOnSubscribe bool

	// ReserveURCB, when true, reserves the URCB before enabling.
	// Only meaningful for unbuffered RCBs.
	ReserveURCB bool

	// LD is the logical device for lifecycle operations
	// (AutoEnable, GIOnSubscribe, ReserveURCB). Required when
	// any lifecycle option is set.
	LD string

	// RCBItemID is the RCB MMS item ID for lifecycle operations.
	// Required when any lifecycle option is set.
	RCBItemID string

	// MaxSegmentBytes is the budget of the segments of the segmented
	// reports (IEC 61850-8-1 17.2.2, SubSeqNum and MoreSegmentsFollow)
	// the subscription buffers until their last arrives, in bytes of the
	// decoded segments as estimated by the client, over all its partial
	// reports (one per RptID); zero or less means
	// [DefaultMaxSegmentBytes]. A partial report that would take the
	// total beyond it is dropped and counted in
	// [ReportSubscriptionStats.PartialReportsDropped].
	MaxSegmentBytes int

	// SegmentTimeout is the time from the first segment of a segmented
	// report within which its last segment must arrive; zero or less
	// means [DefaultSegmentTimeout]. A partial report still incomplete
	// then is dropped, its segments released, and counted in
	// [ReportSubscriptionStats.PartialReportsDropped].
	SegmentTimeout time.Duration
}

// SubscribeReport creates a subscription that delivers decoded IEC 61850
// reports matching the specified RptID pattern.
//
// The caller must read from the [ReportSubscription.Reports] channel to
// avoid backpressure. Overflow behavior is controlled by
// [SubscribeReportOptions.OverflowPolicy].
//
// Lifecycle options (AutoEnable, GIOnSubscribe, ReserveURCB) allow
// the subscription to configure and enable the RCB automatically.
// These require LD and RCBItemID to be set in options. The caller can
// still configure RCBs manually via [Client.SetReportControlBlock] and
// subscribe passively by not setting any lifecycle options.
//
// Call [ReportSubscription.Close] when done. The subscription is also
// closed when the client is closed.
//
// The context is the lifetime of the subscription, not only of this
// call: it bounds the setup requests (reserve, enable, GI), and when it
// ends afterwards, by cancellation or by its deadline, the subscription
// is closed as by [ReportSubscription.Close], including the remote
// cleanup. Pass a context that lives as long as the subscription
// should; with a timeout context around the call
// (context.WithTimeout followed by defer cancel()) the subscription
// closes when the calling function returns or when the timeout passes.
//
// Lifecycle operations are not atomic. If subscription setup fails
// partway through, some RCB state (e.g., Resv, DatSet) may already
// have been changed on the server. Rollback is best-effort: the
// library attempts to undo prior writes, but network or server
// errors during cleanup are logged and otherwise ignored.
//
// SetReportControlBlock write ordering: configuration fields are
// written first, RptEna is always written last. This is an IEC 61850
// invariant — the library does not promise atomic RCB updates. See
// [Client.SetReportControlBlock] for details.
func (c *Client) SubscribeReport(ctx context.Context, rptID string, opts SubscribeReportOptions) (*ReportSubscription, error) {
	if err := c.checkOpen(); err != nil {
		return nil, err
	}
	if rptID == "" {
		return nil, fmt.Errorf("iec61850: subscribe report: %w: empty RptID", ErrInvalidArgument)
	}

	queueSize := opts.QueueSize
	if queueSize <= 0 {
		queueSize = 64
	}

	m, err := newReportMatcher(opts.MatchMode, rptID)
	if err != nil {
		return nil, fmt.Errorf("iec61850: subscribe report: %w", err)
	}

	var reserved bool

	// Lifecycle: reserve URCB if requested
	if opts.ReserveURCB {
		if opts.LD == "" || opts.RCBItemID == "" {
			return nil, fmt.Errorf("iec61850: subscribe report: ReserveURCB requires LD and RCBItemID")
		}
		if err := c.ReserveURCB(ctx, opts.LD, opts.RCBItemID); err != nil {
			return nil, fmt.Errorf("iec61850: subscribe report: reserve URCB: %w", err)
		}
		reserved = true
	}

	rollback := func() {
		if reserved {
			_ = c.ReleaseURCB(ctx, opts.LD, opts.RCBItemID)
		}
	}

	if opts.AutoEnable && (opts.LD == "" || opts.RCBItemID == "") {
		rollback()
		return nil, fmt.Errorf("iec61850: subscribe report: AutoEnable requires LD and RCBItemID")
	}

	ctx, cancel := context.WithCancel(ctx)

	sub := &ReportSubscription{
		ch:           make(chan *ReportIndication, queueSize),
		done:         make(chan struct{}),
		cancelFn:     cancel,
		client:       c,
		rptID:        rptID,
		matcher:      m,
		overflow:     opts.OverflowPolicy,
		onOverflow:   opts.OnOverflow,
		cloneReports: opts.CloneReports,
		didReserve:   reserved,
		lifecycleLD:  opts.LD,
		lifecycleID:  opts.RCBItemID,
		segMaxBytes:  opts.MaxSegmentBytes,
		segTimeout:   opts.SegmentTimeout,
	}

	if !c.registerSubscription(rptID, sub) {
		cancel()
		close(sub.done)
		close(sub.ch)
		rollback()
		return nil, ErrClosed
	}

	// Lifecycle: enable RCB if requested. The subscription is registered
	// first: the server may send a report (a BRCB replaying its buffer)
	// as soon as it has answered the write, before this call returns.
	if opts.AutoEnable {
		if err := c.SetReportControlBlock(ctx, opts.LD, opts.RCBItemID, RCBUpdate{
			Fields: RCBFieldRptEna,
			RptEna: true,
		}); err != nil {
			_ = sub.Close()
			return nil, fmt.Errorf("iec61850: subscribe report: auto-enable: %w", err)
		}
		sub.mu.Lock()
		sub.didEnable = true
		sub.mu.Unlock()
	}

	// Lifecycle: trigger GI if requested.
	// After registration, sub.Close() handles all cleanup (remote
	// disable + release), so rollback() is not called here.
	if opts.GIOnSubscribe {
		if opts.LD == "" || opts.RCBItemID == "" {
			_ = sub.Close()
			return nil, fmt.Errorf("iec61850: subscribe report: GIOnSubscribe requires LD and RCBItemID")
		}
		if err := c.TriggerGI(ctx, opts.LD, opts.RCBItemID); err != nil {
			_ = sub.Close()
			return nil, fmt.Errorf("iec61850: subscribe report: GI: %w", err)
		}
	}

	go func() {
		<-ctx.Done()
		_ = sub.Close()
	}()

	c.logger.Debug("iec61850: subscribe report", "rptID", rptID, "queueSize", queueSize,
		"matchMode", opts.MatchMode, "overflow", opts.OverflowPolicy)
	return sub, nil
}

// --- subscription dispatch on Client ---

// initReportDispatch ensures the report handler is installed on the
// underlying MMS client. Called lazily on first subscription.
func (c *Client) initReportDispatch() {
	c.reportOnce.Do(func() {
		c.reportMu.Lock()
		c.reportSubs = make(map[string][]*ReportSubscription)
		if c.mmsClient != nil && c.checkOpen() == nil {
			// Closes the subscriptions when the association ends.
			c.watchStop, c.watchDone = make(chan struct{}), make(chan struct{})
			go c.watchAssociation(c.watchStop, c.watchDone)
		}
		c.reportMu.Unlock()
		if c.mmsClient != nil {
			// The reports of the control model that a control write or an
			// OperateWait waits for are taken by go-mms report watches
			// (writeControlValue, OperateWait), which go-mms fills on its
			// reader without running application code: a LastApplError
			// comes before the negative response to its control write
			// (IEC 61850-8-1 20.11) and is in the write's watch when the
			// response returns. The others reach handleInformationReport
			// on the delivery goroutine.
			c.mmsClient.OnInformationReport(c.handleInformationReport)
		}
	})
}

// registerSubscription adds a subscription to the dispatch table.
// Returns false if the client has been closed (reportSubs is nil).
func (c *Client) registerSubscription(rptID string, sub *ReportSubscription) bool {
	c.initReportDispatch()
	c.reportMu.Lock()
	defer c.reportMu.Unlock()
	if c.reportSubs == nil {
		return false
	}
	c.reportSubs[rptID] = append(c.reportSubs[rptID], sub)
	return true
}

// unregisterSubscription removes a specific subscription from the
// dispatch table. If multiple subscriptions share the same key, only
// the matching pointer is removed.
func (c *Client) unregisterSubscription(sub *ReportSubscription) {
	c.reportMu.Lock()
	defer c.reportMu.Unlock()
	if c.reportSubs == nil {
		return
	}
	key := sub.rptID
	subs := c.reportSubs[key]
	for i, s := range subs {
		if s == sub {
			c.reportSubs[key] = append(subs[:i], subs[i+1:]...)
			break
		}
	}
	if len(c.reportSubs[key]) == 0 {
		delete(c.reportSubs, key)
	}
}

// handleInformationReport is the MMS-level callback installed on the
// MMS client. It decodes incoming reports and dispatches them to all
// matching subscriptions.
// handleInformationReport decodes incoming report indications and
// dispatches them to matching subscriptions.
//
// IMPORTANT: for non-segmented reports, the same *ReportIndication
// pointer is delivered to every matching subscription. Subscribers
// must treat received reports as immutable. Mutating a delivered
// report (e.g., modifying Values or Inclusion slices) will corrupt
// data for other subscribers. If mutation is needed, copy the report
// first.
func (c *Client) handleInformationReport(report *mms.InformationReportIndication) {
	if report != nil && report.LostBefore > 0 {
		c.noteClientLost(report.LostBefore)
	}
	if report == nil || len(report.Values) == 0 {
		c.logger.Debug("iec61850: received empty information report")
		return
	}
	// A report of the control model that no write or OperateWait
	// watched: kept for ReadLastApplError, not dispatched to an RCB.
	if c.handleControlReport(report) {
		return
	}
	ri, err := decodeReportIndication(report.Values, c.logger)
	if err != nil {
		c.logger.Warn("iec61850: failed to decode report", "error", err)
		return
	}

	c.reportMu.RLock()
	matches := c.findSubscriptions(ri.RptID)
	c.reportMu.RUnlock()

	if len(matches) == 0 {
		c.logger.Debug("iec61850: no subscription for report", "rptID", ri.RptID)
		return
	}

	for _, sub := range matches {
		delivered := ri
		if delivered.OptFlds.Has(OptFldSegmentation) {
			assembled := sub.handleSegment(delivered)
			if assembled == nil {
				continue
			}
			delivered = assembled
		}
		if sub.cloneReports {
			delivered = delivered.clone()
		}
		sub.deliver(delivered, c.logger)
	}
}

// noteClientLost tells every subscription that go-mms's report queue lost
// n reports, whose report control blocks nobody knows.
func (c *Client) noteClientLost(n uint64) {
	c.reportMu.RLock()
	var all []*ReportSubscription
	for _, subs := range c.reportSubs {
		all = append(all, subs...)
	}
	c.reportMu.RUnlock()
	for _, sub := range all {
		sub.mu.Lock()
		sub.clientLost += n
		sub.mu.Unlock()
	}
	c.logger.Warn("iec61850: the client's report queue lost reports", "lost", n)
}

// announcedLocked returns ri, or a copy of it that announces the losses
// before it; the caller holds s.mu. A delivered report is shared between
// subscriptions, so it is never changed in place.
func (s *ReportSubscription) announcedLocked(ri *ReportIndication) *ReportIndication {
	if s.lost == 0 && s.clientLost == 0 {
		return ri
	}
	c := ri.clone()
	c.LostBefore, c.ClientLostBefore = s.lost, s.clientLost
	return c
}

// findSubscriptions returns all subscriptions matching the given rptID.
// Checks exact-key matches first, then glob matches across all keys.
func (c *Client) findSubscriptions(rptID string) []*ReportSubscription {
	var result []*ReportSubscription

	// Exact-key match
	if subs, ok := c.reportSubs[rptID]; ok {
		result = append(result, subs...)
	}

	// Glob matches (skip exact-key entries already collected)
	for key, subs := range c.reportSubs {
		if key == rptID {
			continue
		}
		for _, sub := range subs {
			if sub.matcher != nil && sub.matcher.matches(rptID) {
				result = append(result, sub)
			}
		}
	}

	return result
}

// deliver sends a report to the subscription channel, applying the
// configured overflow policy.
//
// For [OverflowBlock], the lock is released before the blocking send
// to avoid stalling Close/shutdown while the channel is full. For
// [OverflowCallback], the lock is released before OnOverflow is called.
func (s *ReportSubscription) deliver(ri *ReportIndication, logger interface{ Warn(string, ...any) }) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}

	switch s.overflow {
	case OverflowDropNewest:
		dropped := false
		select {
		case s.ch <- s.announcedLocked(ri):
			s.lost, s.clientLost = 0, 0
		default:
			s.reportsDropped.Add(1)
			s.lost++
			dropped = true
		}
		s.mu.Unlock()
		if dropped {
			logger.Warn("iec61850: report dropped (queue full)", "rptID", ri.RptID)
		}

	case OverflowDropOldest:
		evicted := 0
		for {
			select {
			case s.ch <- s.announcedLocked(ri):
				s.lost, s.clientLost = 0, 0
				s.mu.Unlock()
				for range evicted {
					logger.Warn("iec61850: report dropped (oldest evicted)", "rptID", ri.RptID)
				}
				return
			default:
			}
			select {
			case old := <-s.ch:
				// The evicted report and the losses it announced are
				// announced by the next one.
				s.reportsDropped.Add(1)
				s.lost += old.LostBefore + 1
				s.clientLost += old.ClientLostBefore
				evicted++
			default:
			}
		}

	case OverflowBlock:
		ch := s.ch
		done := s.done
		ann := s.announcedLocked(ri)
		lost, clientLost := ann.LostBefore, ann.ClientLostBefore
		s.delivering.Add(1)
		s.mu.Unlock()
		select {
		case ch <- ann:
			s.mu.Lock()
			s.lost -= lost
			s.clientLost -= clientLost
			s.mu.Unlock()
		case <-done:
		}
		s.delivering.Done()
		return

	case OverflowCallback:
		select {
		case s.ch <- s.announcedLocked(ri):
			s.lost, s.clientLost = 0, 0
			s.mu.Unlock()
			return
		default:
		}
		// The queue is full: the decision is taken under the lock, the
		// callback runs without it, so it may call Close and the other
		// methods of the subscription.
		s.lost++
		onOverflow := s.onOverflow
		s.mu.Unlock()
		s.reportsDropped.Add(1)
		if onOverflow == nil {
			logger.Warn("iec61850: report dropped (queue full, no callback)", "rptID", ri.RptID)
			return
		}
		s.callOnOverflow(onOverflow, ri)
	}
}

// callOnOverflow calls the OnOverflow callback. A call that does not
// return normally is logged at error level and counted: a panic is
// recovered (logged with its stack) and delivery goes on; a call of
// runtime.Goexit cannot be stopped and ends the goroutine that delivers
// the reports (see [SubscribeReportOptions.OnOverflow]).
func (s *ReportSubscription) callOnOverflow(onOverflow func(*ReportIndication), ri *ReportIndication) {
	normal := false
	defer func() {
		if r := recover(); r != nil {
			s.callbacksRecovered.Add(1)
			s.client.logger.Error("iec61850: OnOverflow callback panicked", "panic", panicval.String(r), "rptID", ri.RptID,
				"stack", string(debug.Stack()))
			return
		}
		if !normal {
			s.callbacksRecovered.Add(1)
			s.client.logger.Error("iec61850: OnOverflow callback called runtime.Goexit", "rptID", ri.RptID)
		}
	}()
	onOverflow(ri)
	normal = true
}

// logLine is a Warn line taken under a lock and written after it.
type logLine struct {
	msg  string
	args []any
}

// warnLocked records a Warn line for unlockAndLog. Must be called with
// s.mu held; the arguments are plain values.
func (s *ReportSubscription) warnLocked(msg string, args ...any) {
	s.pendingLogs = append(s.pendingLogs, logLine{msg: msg, args: args})
}

// unlockAndLog releases s.mu, then writes the lines recorded under it.
func (s *ReportSubscription) unlockAndLog() {
	lines := s.pendingLogs
	s.pendingLogs = nil
	s.mu.Unlock()
	for _, l := range lines {
		s.client.logger.Warn(l.msg, l.args...)
	}
}

// --- Segmented report reassembly ---

// handleSegment buffers segmented report parts and returns the
// assembled report when all segments have arrived. Returns nil
// while segments are still pending.
//
// Each RptID has its own partial report, so segments of different report
// control blocks may arrive interleaved. The buffered segments are
// bounded by the byte budget of the subscription (MaxSegmentBytes, over
// all its partial reports), by the time limit from the first segment
// (SegmentTimeout), by 65536 segments per report and by 64 partial
// reports; a partial report beyond one of them is dropped and counted,
// as is one that a later report of the same RptID interrupts. Sequence
// mismatches and buffer resets are logged as warnings.
func (s *ReportSubscription) handleSegment(ri *ReportIndication) *ReportIndication {
	s.mu.Lock()
	defer s.unlockAndLog()
	if s.closed {
		return nil
	}

	p := s.partials[ri.RptID]
	if ri.SubSeqNum == 0 {
		if p != nil {
			s.warnLocked("iec61850: segment buffer reset (new sequence started)",
				"rptID", ri.RptID, "prevSeq", p.seqNum, "newSeq", ri.SeqNum,
				"buffered", len(p.segs))
			s.dropPartialLocked(ri.RptID)
		}
		return s.startSegmentsLocked(ri)
	}

	if p == nil || ri.SeqNum != p.seqNum {
		var expected uint32
		if p != nil {
			expected = p.seqNum
		}
		s.warnLocked("iec61850: segment sequence mismatch (resetting buffer)",
			"rptID", ri.RptID, "expected", expected, "got", ri.SeqNum,
			"active", p != nil, "buffered", s.bufferedLocked(ri.RptID))
		if p != nil {
			s.dropPartialLocked(ri.RptID)
		}
		return s.startSegmentsLocked(ri)
	}

	// SubSeqNum is INT16U (IEC 61850-7-2 clause 17, report format), so a
	// report has at most 65536 segments. A peer that keeps sending
	// MoreSegments beyond that cannot grow the buffer without bound:
	// the partial report is dropped.
	n := len(p.segs)
	if n > math.MaxUint16 {
		s.warnLocked("iec61850: segmented report exceeds 65536 segments (dropped)",
			"rptID", ri.RptID, "seqNum", ri.SeqNum)
		s.dropPartialLocked(ri.RptID)
		return nil
	}
	maxBytes, _ := s.segmentLimits()
	size := segmentSize(ri)
	if size > maxBytes-s.segBytes {
		s.warnLocked("iec61850: segmented report exceeds MaxSegmentBytes (dropped)",
			"rptID", ri.RptID, "seqNum", ri.SeqNum, "segments", n+1, "maxBytes", maxBytes)
		s.dropPartialLocked(ri.RptID)
		return nil
	}
	expectedSubSeq := uint32(n)
	if ri.SubSeqNum != expectedSubSeq {
		s.warnLocked("iec61850: non-contiguous SubSeqNum",
			"rptID", ri.RptID, "expected", expectedSubSeq, "got", ri.SubSeqNum)
	}

	p.segs = append(p.segs, ri)
	p.bytes += size
	s.segBytes += size

	if ri.MoreSegments {
		return nil
	}

	assembled := s.assembleSegments(p.segs)
	s.releasePartialLocked(ri.RptID)
	if assembled == nil {
		s.partialDropped.Add(1)
	}
	return assembled
}

// bufferedLocked returns the segments buffered for rptID. Must be called
// with s.mu held.
func (s *ReportSubscription) bufferedLocked(rptID string) int {
	if p := s.partials[rptID]; p != nil {
		return len(p.segs)
	}
	return 0
}

// segmentLimits returns the byte budget and the time limit of the
// reassembly, with the defaults filled in.
func (s *ReportSubscription) segmentLimits() (int, time.Duration) {
	maxBytes, timeout := s.segMaxBytes, s.segTimeout
	if maxBytes <= 0 {
		maxBytes = DefaultMaxSegmentBytes
	}
	if timeout <= 0 {
		timeout = DefaultSegmentTimeout
	}
	return maxBytes, timeout
}

// startSegmentsLocked starts a partial report with ri, its first segment
// (or the segment that interrupted another report of its RptID); ri
// itself is returned when it has no more segments. The caller has ended
// any partial report of ri.RptID. Must be called with s.mu held.
func (s *ReportSubscription) startSegmentsLocked(ri *ReportIndication) *ReportIndication {
	if !ri.MoreSegments {
		return ri
	}
	maxBytes, timeout := s.segmentLimits()
	size := segmentSize(ri)
	if size > maxBytes-s.segBytes {
		s.warnLocked("iec61850: segmented report exceeds MaxSegmentBytes (dropped)",
			"rptID", ri.RptID, "seqNum", ri.SeqNum, "segments", 1, "maxBytes", maxBytes)
		s.partialDropped.Add(1)
		return nil
	}
	if len(s.partials) >= maxPartialReports {
		s.dropOldestPartialLocked()
	}
	if s.partials == nil {
		s.partials = make(map[string]*partialReport)
	}
	s.segGen++
	gen := s.segGen
	rptID := ri.RptID
	s.partials[rptID] = &partialReport{
		segs:   []*ReportIndication{ri},
		seqNum: ri.SeqNum,
		bytes:  size,
		gen:    gen,
		timer:  time.AfterFunc(timeout, func() { s.expireSegments(rptID, gen) }),
	}
	s.segBytes += size
	return nil
}

// dropOldestPartialLocked drops the partial report started first. Must
// be called with s.mu held.
func (s *ReportSubscription) dropOldestPartialLocked() {
	oldest, oldestGen := "", uint64(0)
	for id, p := range s.partials {
		if oldest == "" || p.gen < oldestGen {
			oldest, oldestGen = id, p.gen
		}
	}
	s.warnLocked("iec61850: too many partial segmented reports (oldest dropped)",
		"rptID", oldest, "max", maxPartialReports)
	s.dropPartialLocked(oldest)
}

// expireSegments drops the partial report of rptID started as generation
// gen when it is still incomplete at its time limit.
func (s *ReportSubscription) expireSegments(rptID string, gen uint64) {
	s.mu.Lock()
	defer s.unlockAndLog()
	p := s.partials[rptID]
	if p == nil || p.gen != gen {
		return
	}
	_, timeout := s.segmentLimits()
	s.warnLocked("iec61850: segmented report incomplete after SegmentTimeout (dropped)",
		"rptID", rptID, "seqNum", p.seqNum, "segments", len(p.segs), "timeout", timeout)
	s.dropPartialLocked(rptID)
}

// dropPartialLocked gives up the partial report of rptID and counts it.
// Must be called with s.mu held.
func (s *ReportSubscription) dropPartialLocked(rptID string) {
	if s.partials[rptID] != nil {
		s.partialDropped.Add(1)
	}
	s.releasePartialLocked(rptID)
}

// releasePartialLocked releases the segments of rptID's partial report
// and stops its time limit. Must be called with s.mu held.
func (s *ReportSubscription) releasePartialLocked(rptID string) {
	p := s.partials[rptID]
	if p == nil {
		return
	}
	p.timer.Stop()
	s.segBytes -= p.bytes
	delete(s.partials, rptID)
	if len(s.partials) == 0 {
		s.partials = nil
	}
}

// resetAllSegmentsLocked releases every partial report without counting
// it. Must be called with s.mu held.
func (s *ReportSubscription) resetAllSegmentsLocked() {
	for id := range s.partials {
		s.releasePartialLocked(id)
	}
	s.segBytes = 0
}

// segmentOverhead is the estimated size of a decoded segment without its
// members: the ReportIndication, its slice headers and its strings'
// headers.
const segmentOverhead = 256

// segmentSize estimates the memory a buffered segment holds: its fixed
// part, the inclusion bit string (one bool per data set member), the
// data references, reason codes and values.
func segmentSize(ri *ReportIndication) int {
	n := segmentOverhead + len(ri.RptID) + len(ri.DatSet) + len(ri.EntryID) + len(ri.Inclusion) + len(ri.ReasonCodes)
	for _, r := range ri.DataReferences {
		n += 16 + len(r)
	}
	for _, v := range ri.Values {
		n += 8 + valueFootprint(v.MMS(), 0)
	}
	return n
}

// valueFootprintBase is the estimated fixed size of one decoded value:
// the mms.Value, the Value wrapper and the pointers to them. It is an
// upper bound of their real size on every platform
// (TestValueFootprint_UpperBound).
const valueFootprintBase = 256

// valueFootprint estimates the memory of a decoded MMS value: a fixed
// part and its content, members of structures and arrays included (to a
// nesting of 64, which go-mms does not exceed). The estimate is an upper
// bound of what go-mms retains for every value type: variable-length
// content is counted at its decoded size (8 bytes per object identifier
// arc, one byte per octet otherwise).
func valueFootprint(v *mms.Value, depth int) int {
	const base = valueFootprintBase
	if v == nil {
		return 0
	}
	switch v.Type() {
	case mms.ValueTypeVisibleString:
		s, _ := v.VisibleString()
		return base + len(s)
	case mms.ValueTypeMmsString:
		s, _ := v.MmsString()
		return base + len(s)
	case mms.ValueTypeOctetString:
		b, _ := v.OctetString()
		return base + len(b)
	case mms.ValueTypeBitString:
		b, _ := v.BitString()
		return base + len(b)
	case mms.ValueTypeBooleanArray:
		b, _, _ := v.BooleanArray()
		return base + len(b)
	case mms.ValueTypeObjectIdentifier:
		arcs, _ := v.ObjectIdentifier()
		return base + 8*len(arcs)
	case mms.ValueTypeStructure, mms.ValueTypeArray:
		if depth >= 64 {
			return base
		}
		elems, ok := v.Structure()
		if !ok {
			elems, _ = v.ArrayElements()
		}
		n := base
		for _, e := range elems {
			n += 8 + valueFootprint(e, depth+1)
		}
		return n
	default:
		return base
	}
}

// assembleSegments combines buffered segment reports into a single
// logical report. Validates that metadata (RptID, DatSet, ConfRev,
// OptFlds) is consistent across all segments. It returns nil, and logs a
// warning, when the segments do not form one report: then the partial
// report is dropped rather than delivered as if it were complete.
func (s *ReportSubscription) assembleSegments(segs []*ReportIndication) *ReportIndication {
	if len(segs) == 0 {
		return nil
	}

	first := segs[0]

	for i := 1; i < len(segs); i++ {
		seg := segs[i]
		if seg.RptID != first.RptID ||
			seg.DatSet != first.DatSet ||
			seg.ConfRev != first.ConfRev ||
			seg.OptFlds != first.OptFlds {
			s.warnLocked("iec61850: segment metadata mismatch, report dropped",
				"rptID", first.RptID,
				"segment", i,
				"mismatchRptID", seg.RptID != first.RptID,
				"mismatchDatSet", seg.DatSet != first.DatSet,
				"mismatchConfRev", seg.ConfRev != first.ConfRev,
				"mismatchOptFlds", seg.OptFlds != first.OptFlds)
			return nil
		}
	}

	result := &ReportIndication{
		RptID:     first.RptID,
		OptFlds:   first.OptFlds,
		SeqNum:    first.SeqNum,
		DatSet:    first.DatSet,
		BufOvfl:   first.BufOvfl,
		EntryID:   append([]byte(nil), first.EntryID...),
		ConfRev:   first.ConfRev,
		Timestamp: first.Timestamp,
	}

	hasDataRefs := first.OptFlds.Has(OptFldDataRef)
	hasReasonCodes := first.OptFlds.Has(OptFldReasonCode)

	// IEC 61850-8-1 §17.2.1: the inclusion bitstring has one bit per
	// data set member, so every segment carries
	// a full-width inclusion bitstring with the bits of its own members.
	// The assembled report ORs them and lists the members in data set
	// order.
	width := len(first.Inclusion)
	type member struct {
		value  *Value
		ref    string
		reason ReasonCode
	}
	members := make([]*member, width)

	for _, seg := range segs {
		if len(seg.Inclusion) != width {
			s.warnLocked("iec61850: segment inclusion width mismatch, report dropped",
				"rptID", first.RptID, "expected", width, "got", len(seg.Inclusion))
			return nil
		}
		segIncCount := 0
		for _, inc := range seg.Inclusion {
			if inc {
				segIncCount++
			}
		}

		if len(seg.Values) != segIncCount {
			s.warnLocked("iec61850: segment cardinality mismatch (values vs inclusion), report dropped",
				"rptID", first.RptID, "expected", segIncCount, "gotValues", len(seg.Values))
			return nil
		}
		if hasDataRefs && len(seg.DataReferences) != segIncCount {
			s.warnLocked("iec61850: segment cardinality mismatch (data refs vs inclusion), report dropped",
				"rptID", first.RptID, "expected", segIncCount, "gotRefs", len(seg.DataReferences))
			return nil
		}
		if hasReasonCodes && len(seg.ReasonCodes) != segIncCount {
			s.warnLocked("iec61850: segment cardinality mismatch (reason codes vs inclusion), report dropped",
				"rptID", first.RptID, "expected", segIncCount, "gotReasons", len(seg.ReasonCodes))
			return nil
		}

		k := 0
		for i, inc := range seg.Inclusion {
			if !inc {
				continue
			}
			if members[i] != nil {
				s.warnLocked("iec61850: member reported in two segments, report dropped",
					"rptID", first.RptID, "member", i)
				return nil
			}
			m := &member{value: seg.Values[k]}
			if hasDataRefs {
				m.ref = seg.DataReferences[k]
			}
			if hasReasonCodes {
				m.reason = seg.ReasonCodes[k]
			}
			members[i] = m
			k++
		}
	}

	result.Inclusion = make([]bool, width)
	for i, m := range members {
		if m == nil {
			continue
		}
		result.Inclusion[i] = true
		result.Values = append(result.Values, m.value)
		if hasDataRefs {
			result.DataReferences = append(result.DataReferences, m.ref)
		}
		if hasReasonCodes {
			result.ReasonCodes = append(result.ReasonCodes, m.reason)
		}
	}

	return result
}

// --- Report matching ---

type reportMatcher struct {
	mode    RptMatchMode
	pattern string
}

func newReportMatcher(mode RptMatchMode, pattern string) (*reportMatcher, error) {
	switch mode {
	case RptMatchExact:
		return &reportMatcher{mode: RptMatchExact, pattern: pattern}, nil
	case RptMatchGlob:
		if _, err := path.Match(pattern, ""); err != nil {
			return nil, fmt.Errorf("invalid glob pattern %q: %w", pattern, err)
		}
		return &reportMatcher{mode: RptMatchGlob, pattern: pattern}, nil
	default:
		return nil, fmt.Errorf("unknown report match mode %d", mode)
	}
}

func (m *reportMatcher) matches(rptID string) bool {
	switch m.mode {
	case RptMatchExact:
		return rptID == m.pattern
	case RptMatchGlob:
		ok, _ := path.Match(m.pattern, rptID)
		return ok
	default:
		return false
	}
}
