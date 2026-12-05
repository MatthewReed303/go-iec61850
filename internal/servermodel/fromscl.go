// SPDX-License-Identifier: MIT

package servermodel

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/otfabric/go-iec61850/scl"
)

// Options control how [FromSCLWithOptions] builds a model.
type Options struct {
	// InstanceDomainNames names each logical device (MMS domain) by its
	// LDevice@inst alone ("InteropLD"), as go-iec61850 did before v1.7.0.
	// By default a logical device has its IEC 61850-8-1 name, as the
	// other IEC 61850 stacks give it: LDevice@ldName when the SCL has
	// one, otherwise the IED name followed by the instance
	// ("InteropIEDInteropLD"). Data set members, and the references the
	// server builds from the domain (data sets, report, GOOSE and SV
	// control blocks), follow the name.
	InstanceDomainNames bool

	// MaxExpandedNodes is the number of data objects and data
	// attributes (DO, SDO, DA and BDA, each counted once per place in
	// the model it is expanded to) the expansion of the type templates
	// may produce, together with the report control block instances
	// (one per instance of an indexed ReportControl); zero or less
	// means [scl.DefaultMaxExpandedNodes].
	// Beyond it [FromSCLWithOptions] fails with an error that wraps
	// [scl.ErrLimitExceeded].
	MaxExpandedNodes int

	// Budget, when non-nil, is shared by the [FromSCLWithOptions]
	// calls that build models from one document (one per IED): the
	// limit then applies to them together, and MaxExpandedNodes is not
	// used.
	Budget *Budget

	// MaxTypeDepth is the number of type references (a DO's DOType,
	// then each SDO's DOType and each Struct DA's or BDA's DAType) one
	// path of the expansion may follow; zero or less means
	// [scl.DefaultMaxTypeDepth]. Beyond it [FromSCLWithOptions] fails
	// with an error that wraps [scl.ErrLimitExceeded].
	MaxTypeDepth int

	// Templates, when non-nil, are the lookups of the document built
	// once by [NewTemplates], shared by the [FromSCLWithOptions] calls
	// that build models from that document. They must have been built
	// from the same document.
	Templates *Templates
}

// Templates are the lookups [FromSCLWithOptions] needs from one
// document: the type templates by ID, the IEDs by name and the GSE and
// SMV addresses of each access point. Building them costs one pass over
// the document; they are not changed afterwards.
type Templates struct {
	doc        *scl.SCL
	lnodeTypes map[string]*scl.LNodeType
	doTypes    map[string]*scl.DOType
	daTypes    map[string]*scl.DAType
	enumTypes  map[string]*scl.EnumType
	ieds       map[string]*scl.IED
	servers    map[apKey]*scl.AccessPoint
	gse        map[apKey]map[string]*scl.GSEAddress
	smv        map[apKey]map[string]*scl.SMVAddress
}

// apKey names an access point of an IED.
type apKey struct{ ied, ap string }

// NewTemplates builds the lookups of s for [Options.Templates]. An
// LNodeType ID, IED name or AccessPoint name (with a Server) given twice
// resolves to the first (as a linear search in document order does); a
// DOType, DAType or EnumType ID given twice to the last. Duplicates are reported by scl/validate,
// not here.
func NewTemplates(s *scl.SCL) *Templates {
	dtt := &s.DataTypeTemplates
	t := &Templates{
		doc:        s,
		lnodeTypes: make(map[string]*scl.LNodeType, len(dtt.LNodeTypes)),
		doTypes:    make(map[string]*scl.DOType, len(dtt.DOTypes)),
		daTypes:    make(map[string]*scl.DAType, len(dtt.DATypes)),
		enumTypes:  make(map[string]*scl.EnumType, len(dtt.EnumTypes)),
		ieds:       make(map[string]*scl.IED, len(s.IEDs)),
		servers:    map[apKey]*scl.AccessPoint{},
		gse:        map[apKey]map[string]*scl.GSEAddress{},
		smv:        map[apKey]map[string]*scl.SMVAddress{},
	}
	for i := range dtt.LNodeTypes {
		if _, dup := t.lnodeTypes[dtt.LNodeTypes[i].ID]; !dup {
			t.lnodeTypes[dtt.LNodeTypes[i].ID] = &dtt.LNodeTypes[i]
		}
	}
	for i := range dtt.DOTypes {
		t.doTypes[dtt.DOTypes[i].ID] = &dtt.DOTypes[i]
	}
	for i := range dtt.DATypes {
		t.daTypes[dtt.DATypes[i].ID] = &dtt.DATypes[i]
	}
	for i := range dtt.EnumTypes {
		t.enumTypes[dtt.EnumTypes[i].ID] = &dtt.EnumTypes[i]
	}
	for i := range s.IEDs {
		ied := &s.IEDs[i]
		if _, dup := t.ieds[ied.Name]; dup {
			continue
		}
		t.ieds[ied.Name] = ied
		// The first AccessPoint of each name with a Server, as
		// findServer picks it.
		for j := range ied.AccessPoints {
			ap := &ied.AccessPoints[j]
			k := apKey{ied.Name, ap.Name}
			if _, dup := t.servers[k]; !dup && ap.Server != nil {
				t.servers[k] = ap
			}
		}
	}
	if s.Communication == nil {
		return t
	}
	for i := range s.Communication.SubNetworks {
		sn := &s.Communication.SubNetworks[i]
		for j := range sn.ConnectedAPs {
			cap := &sn.ConnectedAPs[j]
			k := apKey{cap.IEDName, cap.APName}
			for n := range cap.GSEs {
				g := &cap.GSEs[n]
				if t.gse[k] == nil {
					t.gse[k] = map[string]*scl.GSEAddress{}
				}
				t.gse[k][g.LDInst+"/"+g.CBName] = g
			}
			for n := range cap.SMVs {
				a := &cap.SMVs[n]
				if t.smv[k] == nil {
					t.smv[k] = map[string]*scl.SMVAddress{}
				}
				t.smv[k][a.LDInst+"/"+a.CBName] = a
			}
		}
	}
	return t
}

// Budget counts the nodes the expansions of one document may still
// produce. It is not safe for concurrent use.
type Budget struct {
	left, max int
}

// NewBudget returns a budget of max nodes; zero or less means
// [scl.DefaultMaxExpandedNodes].
func NewBudget(max int) *Budget {
	if max <= 0 {
		max = scl.DefaultMaxExpandedNodes
	}
	return &Budget{left: max, max: max}
}

// take counts one node, or fails when the budget is spent.
func (b *Budget) take() error {
	if b.left <= 0 {
		return fmt.Errorf("%w: the type templates expand to more than %d data objects and attributes (MaxExpandedNodes)", scl.ErrLimitExceeded, b.max)
	}
	b.left--
	return nil
}

// FromSCL builds a server [Model] from the first Server element found
// in the specified IED/AccessPoint of the parsed SCL. If apName is
// empty, the first AccessPoint with a Server is used.
//
// Type information (DOType, DAType, EnumType) is resolved from the
// SCL DataTypeTemplates to produce fully expanded data objects with
// their attribute hierarchies. Logical devices get their IEC 61850-8-1
// names (see [Options]). The expansion stops at
// [scl.DefaultMaxExpandedNodes] nodes (data objects, data attributes and
// report control block instances), or at a type reference
// [scl.DefaultMaxTypeDepth] levels deep, with an error that wraps
// [scl.ErrLimitExceeded].
func FromSCL(s *scl.SCL, iedName, apName string) (*Model, error) {
	return FromSCLWithOptions(s, iedName, apName, Options{})
}

// FromSCLWithOptions is [FromSCL] with options.
func FromSCLWithOptions(s *scl.SCL, iedName, apName string, opts Options) (*Model, error) {
	if s == nil {
		return nil, fmt.Errorf("servermodel: nil SCL")
	}

	tmpl := opts.Templates
	if tmpl == nil {
		tmpl = NewTemplates(s)
	} else if tmpl.doc != s {
		return nil, fmt.Errorf("servermodel: Templates built from another document")
	}

	ied := tmpl.ieds[iedName]
	if ied == nil {
		return nil, fmt.Errorf("servermodel: IED %q not found", iedName)
	}

	var srv *scl.Server
	apUsed := apName
	if apName != "" && opts.Templates != nil {
		// Shared lookups: the models of all access points of a document
		// cost no scan of the access points each.
		if ap := tmpl.servers[apKey{iedName, apName}]; ap != nil {
			srv = ap.Server
		}
	} else {
		var err error
		srv, apUsed, err = findServer(ied, apName)
		if err != nil {
			return nil, fmt.Errorf("servermodel: %w", err)
		}
	}
	if srv == nil {
		if apName != "" {
			return nil, fmt.Errorf("servermodel: no Server in IED %q AccessPoint %q", iedName, apName)
		}
		return nil, fmt.Errorf("servermodel: no Server in IED %q", iedName)
	}

	budget := opts.Budget
	if budget == nil {
		budget = NewBudget(opts.MaxExpandedNodes)
	}
	maxDepth := opts.MaxTypeDepth
	if maxDepth <= 0 {
		maxDepth = scl.DefaultMaxTypeDepth
	}
	m := &Model{}
	var warnings []string
	e := &expander{t: tmpl, budget: budget, warnings: &warnings, maxDepth: maxDepth}
	k := apKey{iedName, apUsed}
	gse, smv := tmpl.gse[k], tmpl.smv[k]
	insts := make(map[string]bool, len(srv.LDevices))
	for _, sclLD := range srv.LDevices {
		// The instance identifies a logical device of the server: a
		// second LDevice with it would be a second domain of the same
		// name, or, named by ldName, take the other's name (one MMS
		// domain per logical device, IEC 61850-8-1 9.2.2).
		if insts[sclLD.Inst] {
			return nil, fmt.Errorf("servermodel: LD instance %q twice", sclLD.Inst)
		}
		insts[sclLD.Inst] = true
		ld, err := e.convertLD(&sclLD, gse, smv)
		if err != nil {
			return nil, fmt.Errorf("servermodel: LD %q: %w", sclLD.Inst, err)
		}
		m.LogicalDevices = append(m.LogicalDevices, *ld)
	}
	m.Warnings = warnings

	if !opts.InstanceDomainNames {
		if err := standardDomainNames(m, ied.Name, srv.LDevices); err != nil {
			return nil, fmt.Errorf("servermodel: %w", err)
		}
	}
	for i := range m.LogicalDevices {
		// Each logical device is an MMS domain named by it (IEC 61850-8-1
		// 9.2.2), an MMS Identifier (Table 40): never empty.
		if m.LogicalDevices[i].Name == "" {
			return nil, fmt.Errorf("servermodel: LD %q has an empty domain name", m.LogicalDevices[i].Inst)
		}
	}
	return m, nil
}

// standardDomainNames renames the logical devices of m to their
// IEC 61850-8-1 names (LDevice@ldName, else the IED name followed by the
// instance) and points the data set members at them.
func standardDomainNames(m *Model, iedName string, lds []scl.LDevice) error {
	names := make(map[string]string, len(lds))
	used := make(map[string]string, len(lds))
	for i := range lds {
		name := lds[i].LdName
		if name == "" {
			name = iedName + lds[i].Inst
		}
		if other, dup := used[name]; dup {
			return fmt.Errorf("LDs %q and %q both have the domain name %q", other, lds[i].Inst, name)
		}
		used[name] = lds[i].Inst
		names[lds[i].Inst] = name
	}
	for i := range m.LogicalDevices {
		ld := &m.LogicalDevices[i]
		ld.Name = names[ld.Inst]
		for j := range ld.LogicalNodes {
			for k := range ld.LogicalNodes[j].Logs {
				lg := &ld.LogicalNodes[j].Logs[k]
				if name, ok := names[lg.LogLD]; ok {
					lg.LogLD = name
				}
			}
			for k := range ld.LogicalNodes[j].DataSets {
				ds := &ld.LogicalNodes[j].DataSets[k]
				for n := range ds.Members {
					if name, ok := names[ds.Members[n].LDInst]; ok {
						ds.Members[n].LDInst = name
					}
				}
			}
		}
	}
	return nil
}

func findServer(ied *scl.IED, apName string) (*scl.Server, string, error) {
	if apName != "" {
		for i := range ied.AccessPoints {
			ap := &ied.AccessPoints[i]
			if ap.Name == apName && ap.Server != nil {
				return ap.Server, ap.Name, nil
			}
		}
		return nil, "", nil
	}
	var found *scl.Server
	var name string
	var count int
	for i := range ied.AccessPoints {
		ap := &ied.AccessPoints[i]
		if ap.Server != nil {
			found = ap.Server
			name = ap.Name
			count++
		}
	}
	if count > 1 {
		return nil, "", fmt.Errorf("IED %q has %d AccessPoints with Server elements; specify apName to disambiguate", ied.Name, count)
	}
	return found, name, nil
}

// expander is the state of the expansion of one model.
type expander struct {
	t        *Templates
	budget   *Budget
	warnings *[]string
	maxDepth int
}

// deep is the error of a type reference beyond the depth limit.
func (e *expander) deep() error {
	return fmt.Errorf("%w: the type references nest deeper than %d levels (MaxTypeDepth)", scl.ErrLimitExceeded, e.maxDepth)
}

func (e *expander) convertLD(sclLD *scl.LDevice, gse map[string]*scl.GSEAddress, smv map[string]*scl.SMVAddress) (*LogicalDevice, error) {
	warnings := e.warnings
	ld := &LogicalDevice{Name: sclLD.Inst, Inst: sclLD.Inst}

	if sclLD.LN0 != nil {
		ln, err := e.convertLN(sclLD.LN0, sclLD.Inst)
		if err != nil {
			return nil, fmt.Errorf("LLN0: %w", err)
		}
		for i := range sclLD.LN0.GSEControls {
			gc := &sclLD.LN0.GSEControls[i]
			if gc.Type != "" && gc.Type != "GOOSE" {
				continue // GSSE is not supported
			}
			ln.GoCBs = append(ln.GoCBs, convertGoCB(gc, gse[sclLD.Inst+"/"+gc.Name], sclLD.Inst+"/"+ln.Name, warnings))
		}
		for i := range sclLD.LN0.SMVControls {
			sc := &sclLD.LN0.SMVControls[i]
			if !sc.Multicast {
				// 6 Table 30: multicast="false" is a unicast (USVCB)
				// block (7-2 19.3), which is not implemented; serving
				// it as an MSVCB would misrepresent it.
				if warnings != nil {
					*warnings = append(*warnings, fmt.Sprintf("%s/%s: SampledValueControl %q is unicast (multicast=\"false\", USVCB): not supported, skipped", sclLD.Inst, ln.Name, sc.Name))
				}
				continue
			}
			ln.SvCBs = append(ln.SvCBs, convertSvCB(sc, smv[sclLD.Inst+"/"+sc.Name], sclLD.Inst+"/"+ln.Name, warnings))
		}
		ld.LogicalNodes = append(ld.LogicalNodes, *ln)
	}

	for i := range sclLD.LNs {
		ln, err := e.convertLN(&sclLD.LNs[i], sclLD.Inst)
		if err != nil {
			return nil, fmt.Errorf("LN %s: %w", lnName(&sclLD.LNs[i]), err)
		}
		ld.LogicalNodes = append(ld.LogicalNodes, *ln)
	}
	checkInitialValueRanges(ld, warnings)
	setGroupInitialValues(ld, warnings)

	return ld, nil
}

func lnName(ln *scl.LN) string {
	return ln.Prefix + ln.LNClass + ln.Inst
}

func (e *expander) convertLN(sclLN *scl.LN, ldInst string) (*LogicalNode, error) {
	warnings := e.warnings
	name := lnName(sclLN)
	ln := &LogicalNode{
		Name:    name,
		LNClass: sclLN.LNClass,
	}

	if sclLN.LNType == "" {
		return nil, fmt.Errorf("empty LNType")
	}
	lnt := e.t.lnodeTypes[sclLN.LNType]
	if lnt == nil {
		return nil, fmt.Errorf("unresolved LNodeType %q", sclLN.LNType)
	}

	// The DOIs of each DO name, in document order.
	dois := make(map[string][]*scl.DOI, len(sclLN.DOIs))
	for i := range sclLN.DOIs {
		doi := &sclLN.DOIs[i]
		dois[doi.Name] = append(dois[doi.Name], doi)
	}
	doNames := make(map[string]bool, len(lnt.DOs))
	for _, do := range lnt.DOs {
		doNames[do.Name] = true
		obj, err := e.expandDO(do, nil, 1)
		if err != nil {
			return nil, fmt.Errorf("DO %s: %w", do.Name, err)
		}
		prefix := ldInst + "/" + name + "." + do.Name
		applyDAIOverrides(&obj, dois[obj.Name], prefix, warnings)
		ln.DataObjects = append(ln.DataObjects, obj)
	}

	if warnings != nil {
		for _, doi := range sclLN.DOIs {
			if !doNames[doi.Name] {
				*warnings = append(*warnings, fmt.Sprintf(
					"%s/%s: DOI %q does not match any DO in LNodeType %q",
					ldInst, name, doi.Name, sclLN.LNType))
			}
		}
	}

	for _, sclDS := range sclLN.DataSets {
		ln.DataSets = append(ln.DataSets, convertDataSet(&sclDS))
	}

	for _, sclRpt := range sclLN.Reports {
		rpts, err := expandReport(&sclRpt, e.budget)
		if err != nil {
			return nil, fmt.Errorf("ReportControl %s: %w", sclRpt.Name, err)
		}
		ln.Reports = append(ln.Reports, rpts...)
	}

	for _, sclLog := range sclLN.Logs {
		ln.Logs = append(ln.Logs, convertLog(&sclLog, ldInst))
	}

	if sclLN.SettingControl != nil {
		actSG := sclLN.SettingControl.ActSG
		if actSG == 0 {
			actSG = 1
		}
		ln.SettingGroup = &SettingGroupDef{
			NumOfSGs: sclLN.SettingControl.NumOfSGs,
			ActSG:    actSG,
			ResvTms:  sclLN.SettingControl.ResvTms,
		}
	}

	return ln, nil
}

// expandDO expands DO (or SDO) do, whose DOType is depth type
// references below the logical node.
func (e *expander) expandDO(do scl.DO, visited map[string]bool, depth int) (DataObject, error) {
	warnings := e.warnings
	obj := DataObject{Name: do.Name}
	if err := e.budget.take(); err != nil {
		return obj, err
	}
	if depth > e.maxDepth {
		return obj, e.deep()
	}

	dot, ok := e.t.doTypes[do.Type]
	if !ok {
		return obj, fmt.Errorf("unresolved DOType %q", do.Type)
	}
	obj.CDC = dot.CDC

	if visited == nil {
		visited = make(map[string]bool)
	}
	if visited[do.Type] {
		return obj, nil
	}
	visited[do.Type] = true
	defer delete(visited, do.Type)

	for _, sdo := range dot.SDOs {
		child, err := e.expandDO(scl.DO{Name: sdo.Name, Type: sdo.Type}, visited, depth+1)
		if err != nil {
			return obj, err
		}
		obj.Children = append(obj.Children, child)
	}

	for _, da := range dot.DAs {
		if da.Count > 1 && warnings != nil {
			*warnings = append(*warnings, fmt.Sprintf(
				"DOType %q DA %q: count=%d will be registered as scalar (array expansion not supported)",
				do.Type, da.Name, da.Count))
		}
		attr, err := e.expandDA(da.Name, da.FC, da.BType, da.Type, da.Val, nil, depth+1)
		if err != nil {
			return obj, fmt.Errorf("DA %s: %w", da.Name, err)
		}
		setTrgOps(&attr, da.Dchg, da.Qchg, da.Dupd)
		obj.Attributes = append(obj.Attributes, attr)
	}
	addImpliedSG(&obj)

	return obj, nil
}

// setTrgOps sets the trigger options of a DA on it and all its
// sub-attributes: a BDA has no TrgOp of its own (IEC 61850-7-3 §5.5.2,
// IEC 61850-6 tBDA).
func setTrgOps(a *DataAttribute, dchg, qchg, dupd bool) {
	a.Dchg, a.Qchg, a.Dupd = dchg, qchg, dupd
	for i := range a.Children {
		setTrgOps(&a.Children[i], dchg, qchg, dupd)
	}
}

// expandDA expands DA (or BDA) name, whose DAType, when it is a
// Struct, is depth type references below the logical node.
func (e *expander) expandDA(name, fc, btype, typeRef, val string, visited map[string]bool, depth int) (DataAttribute, error) {
	warnings, enumIdx := e.warnings, e.t.enumTypes
	attr := DataAttribute{
		Name:         name,
		FC:           fc,
		BType:        btype,
		InitialValue: val,
	}
	if err := e.budget.take(); err != nil {
		return attr, err
	}

	if btype == "Enum" && typeRef != "" {
		if et, ok := enumIdx[typeRef]; ok {
			attr.EnumValues = make([]int, len(et.Vals))
			attr.EnumNames = make(map[string]int, len(et.Vals))
			for i, ev := range et.Vals {
				attr.EnumValues[i] = ev.Ord
				attr.EnumNames[ev.Value] = ev.Ord
			}
		}
	}

	if btype != "Struct" {
		return attr, nil
	}
	if typeRef == "" {
		return attr, fmt.Errorf("struct DA %q has no type reference", name)
	}

	dat, ok := e.t.daTypes[typeRef]
	if !ok {
		return attr, fmt.Errorf("unresolved DAType %q for DA %q", typeRef, name)
	}
	if depth > e.maxDepth {
		return attr, e.deep()
	}

	if visited == nil {
		visited = make(map[string]bool)
	}
	if visited[typeRef] {
		return attr, nil
	}
	visited[typeRef] = true
	defer delete(visited, typeRef)

	for _, bda := range dat.BDAs {
		if bda.Count > 1 && warnings != nil {
			*warnings = append(*warnings, fmt.Sprintf(
				"DAType %q BDA %q: count=%d will be registered as scalar (array expansion not supported)",
				typeRef, bda.Name, bda.Count))
		}
		child, err := e.expandDA(bda.Name, fc, bda.BType, bda.Type, bda.Val, visited, depth+1)
		if err != nil {
			return attr, err
		}
		attr.Children = append(attr.Children, child)
	}

	return attr, nil
}

// applyDAIOverrides applies dois, the DOIs named as obj, to obj.
func applyDAIOverrides(obj *DataObject, dois []*scl.DOI, prefix string, warnings *[]string) {
	for _, doi := range dois {
		for _, dai := range doi.DAIs {
			if !setDAIValue(obj, dai.Name, dai) && warnings != nil {
				*warnings = append(*warnings, fmt.Sprintf(
					"%s: DAI %q does not match any attribute", prefix, dai.Name))
			}
		}
		for _, sdi := range doi.SDIs {
			applySDIOverrides(obj, &sdi, prefix, warnings)
		}
	}
}

func applySDIOverrides(obj *DataObject, sdi *scl.SDI, prefix string, warnings *[]string) {
	for i := range obj.Children {
		if obj.Children[i].Name == sdi.Name {
			childPrefix := prefix + "." + sdi.Name
			for _, dai := range sdi.DAIs {
				if !setDAIValue(&obj.Children[i], dai.Name, dai) && warnings != nil {
					*warnings = append(*warnings, fmt.Sprintf(
						"%s: DAI %q does not match any attribute", childPrefix, dai.Name))
				}
			}
			for _, child := range sdi.SDIs {
				applySDIOverrides(&obj.Children[i], &child, childPrefix, warnings)
			}
			return
		}
	}
	for i := range obj.Attributes {
		if obj.Attributes[i].Name == sdi.Name {
			attrPrefix := prefix + "." + sdi.Name
			for _, dai := range sdi.DAIs {
				if !setDAIValueOnAttr(&obj.Attributes[i], dai.Name, dai) && warnings != nil {
					*warnings = append(*warnings, fmt.Sprintf(
						"%s: DAI %q does not match any child", attrPrefix, dai.Name))
				}
			}
			for _, child := range sdi.SDIs {
				applySDIOnAttr(&obj.Attributes[i], &child, attrPrefix, warnings)
			}
			return
		}
	}
	if warnings != nil {
		*warnings = append(*warnings, fmt.Sprintf(
			"%s: SDI %q does not match any child or attribute", prefix, sdi.Name))
	}
}

func applySDIOnAttr(attr *DataAttribute, sdi *scl.SDI, prefix string, warnings *[]string) {
	for i := range attr.Children {
		if attr.Children[i].Name == sdi.Name {
			childPrefix := prefix + "." + sdi.Name
			for _, dai := range sdi.DAIs {
				if !setDAIValueOnAttr(&attr.Children[i], dai.Name, dai) && warnings != nil {
					*warnings = append(*warnings, fmt.Sprintf(
						"%s: DAI %q does not match any child", childPrefix, dai.Name))
				}
			}
			for _, child := range sdi.SDIs {
				applySDIOnAttr(&attr.Children[i], &child, childPrefix, warnings)
			}
			return
		}
	}
	if warnings != nil {
		*warnings = append(*warnings, fmt.Sprintf(
			"%s: SDI %q does not match any child", prefix, sdi.Name))
	}
}

// setDAIValue sets the value of DAI attrName on the attributes of obj
// with that name. A DAI has no FC, so a setting declared under both SG
// and SE (IEC 61850-6 Table 47) gets the value in both.
func setDAIValue(obj *DataObject, attrName string, dai scl.DAI) bool {
	parts := strings.SplitN(attrName, ".", 2)
	found := false
	for i := range obj.Attributes {
		if obj.Attributes[i].Name != parts[0] {
			continue
		}
		if len(parts) == 1 {
			applyDAIVals(&obj.Attributes[i], dai)
			found = true
		} else if setDAIValueOnAttr(&obj.Attributes[i], parts[1], dai) {
			found = true
		}
	}
	return found
}

func setDAIValueOnAttr(attr *DataAttribute, path string, dai scl.DAI) bool {
	parts := strings.SplitN(path, ".", 2)
	for i := range attr.Children {
		if attr.Children[i].Name == parts[0] {
			if len(parts) == 1 {
				applyDAIVals(&attr.Children[i], dai)
			} else {
				return setDAIValueOnAttr(&attr.Children[i], parts[1], dai)
			}
			return true
		}
	}
	return false
}

// applyDAIVals sets the value of a DAI on attr. A Val with sGroup is the
// value of a setting in that setting group (IEC 61850-6 9.5.4.4); a Val
// without sGroup applies to every group. The first Val stays the
// InitialValue, as before setting groups had value banks, until
// setGroupInitialValues picks the active group's.
func applyDAIVals(attr *DataAttribute, dai scl.DAI) {
	var groups map[uint8]string
	plain, hasPlain := "", false
	for _, v := range dai.Vals {
		switch {
		case v.SGroup == 0:
			if !hasPlain {
				plain, hasPlain = v.Value, true
			}
		case v.SGroup <= 255:
			if groups == nil {
				groups = map[uint8]string{}
			}
			if _, dup := groups[uint8(v.SGroup)]; !dup {
				groups[uint8(v.SGroup)] = v.Value
			}
		}
	}
	if groups != nil {
		if hasPlain {
			groups[0] = plain
		} else {
			// No Val for all groups: the others keep the type's value.
			groups[0] = attr.InitialValue
		}
		attr.GroupValues = groups
	}
	attr.InitialValue = dai.Val
	if hasPlain {
		attr.InitialValue = plain
	}
	attr.Overridden = true
}

// addImpliedSG adds the FC=SG attribute that an FC=SE attribute implies
// (IEC 61850-6 Table 47: "fc=SE always also implies fc=SG"), so the
// active group's value can be read when the SCL declares only SE.
func addImpliedSG(obj *DataObject) {
	has := map[string]bool{}
	for _, a := range obj.Attributes {
		if a.FC == "SG" {
			has[a.Name] = true
		}
	}
	for i := range len(obj.Attributes) {
		a := obj.Attributes[i]
		if a.FC != "SE" || has[a.Name] {
			continue
		}
		sg := cloneAttr(a)
		setFC(&sg, "SG")
		obj.Attributes = append(obj.Attributes, sg)
		has[a.Name] = true
	}
}

func cloneAttr(a DataAttribute) DataAttribute {
	if a.Children != nil {
		ch := make([]DataAttribute, len(a.Children))
		for i := range a.Children {
			ch[i] = cloneAttr(a.Children[i])
		}
		a.Children = ch
	}
	return a
}

func setFC(a *DataAttribute, fc string) {
	a.FC = fc
	for i := range a.Children {
		setFC(&a.Children[i], fc)
	}
}

// checkInitialValueRanges reports the SCL values (Val) of the attributes
// of ld that are numbers outside the range of their basic type (an INT8
// of 300, a FLOAT32 of 1e300) as warnings, and drops them: the attribute
// keeps the default value of its type, as an attribute without a Val.
func checkInitialValueRanges(ld *LogicalDevice, warnings *[]string) {
	warn := func(format string, args ...any) {
		if warnings != nil {
			*warnings = append(*warnings, fmt.Sprintf(format, args...))
		}
	}
	var walk func(prefix string, a *DataAttribute)
	walk = func(prefix string, a *DataAttribute) {
		name := prefix + "." + a.Name
		for i := range a.Children {
			walk(name, &a.Children[i])
		}
		for g, text := range a.GroupValues {
			if initialValueOutOfRange(a.BType, text) {
				warn("%s: Val sGroup=%d %q is outside %s: the default value is kept", name, g, text, a.BType)
				a.GroupValues[g] = ""
			}
		}
		if initialValueOutOfRange(a.BType, a.InitialValue) {
			// With values per group, InitialValue is one of them and has
			// been reported above.
			if a.GroupValues == nil {
				warn("%s: Val %q is outside %s: the default value is kept", name, a.InitialValue, a.BType)
			}
			a.InitialValue = ""
		}
	}
	var walkDO func(prefix string, o *DataObject)
	walkDO = func(prefix string, o *DataObject) {
		name := prefix + "." + o.Name
		for i := range o.Children {
			walkDO(name, &o.Children[i])
		}
		for i := range o.Attributes {
			walk(name, &o.Attributes[i])
		}
	}
	for i := range ld.LogicalNodes {
		ln := &ld.LogicalNodes[i]
		for j := range ln.DataObjects {
			walkDO(ld.Inst+"/"+ln.Name, &ln.DataObjects[j])
		}
	}
}

// initialValueOutOfRange reports whether val, an SCL value of basic type
// btype, is a number outside the range of an integer type (INT8 to INT64,
// INT8U to INT32U) or of FLOAT32. Other types, and values that are not a
// number, are left to parseInitialValue.
func initialValueOutOfRange(btype, val string) bool {
	if val == "" {
		return false
	}
	var err error
	switch btype {
	case "INT8", "INT16", "INT24", "INT32", "INT64":
		_, err = strconv.ParseInt(val, 10, btypeToMMS[btype].Size)
	case "INT8U", "INT16U", "INT24U", "INT32U":
		_, err = strconv.ParseUint(val, 10, btypeToMMS[btype].Size)
	case "FLOAT32":
		_, err = strconv.ParseFloat(val, 32)
	}
	return errors.Is(err, strconv.ErrRange)
}

// setGroupInitialValues makes the active group's value (SettingControl
// actSG) the InitialValue of every setting of the LD that has values per
// group, and reports sGroup values beyond numOfSGs (IEC 61850-6 9.5.4.4:
// the sGroup should be checked against numOfSGs).
func setGroupInitialValues(ld *LogicalDevice, warnings *[]string) {
	var sg *SettingGroupDef
	for i := range ld.LogicalNodes {
		if ld.LogicalNodes[i].SettingGroup != nil {
			sg = ld.LogicalNodes[i].SettingGroup
		}
	}
	if sg == nil {
		return
	}
	var walk func(prefix string, a *DataAttribute)
	walk = func(prefix string, a *DataAttribute) {
		name := prefix + "." + a.Name
		for i := range a.Children {
			walk(name, &a.Children[i])
		}
		if a.GroupValues == nil {
			return
		}
		for g := range a.GroupValues {
			if g > sg.NumOfSGs && warnings != nil {
				*warnings = append(*warnings, fmt.Sprintf("%s: Val sGroup=%d exceeds numOfSGs %d: ignored", name, g, sg.NumOfSGs))
			}
		}
		if v, ok := a.GroupValues[sg.ActSG]; ok {
			a.InitialValue = v
		} else {
			a.InitialValue = a.GroupValues[0]
		}
	}
	var walkDO func(prefix string, o *DataObject)
	walkDO = func(prefix string, o *DataObject) {
		name := prefix + "." + o.Name
		for i := range o.Children {
			walkDO(name, &o.Children[i])
		}
		for i := range o.Attributes {
			walk(name, &o.Attributes[i])
		}
	}
	for i := range ld.LogicalNodes {
		ln := &ld.LogicalNodes[i]
		for j := range ln.DataObjects {
			walkDO(ld.Inst+"/"+ln.Name, &ln.DataObjects[j])
		}
	}
}

func convertDataSet(ds *scl.DataSet) DataSetDef {
	def := DataSetDef{Name: ds.Name}
	for _, fcda := range ds.FCDAs {
		m := DataSetMemberDef{
			LDInst: fcda.LDInst,
			LNName: fcda.Prefix + fcda.LNClass + fcda.LNInst,
			FC:     fcda.FC,
		}
		doPath := fcda.DOName
		if fcda.DAName != "" {
			doPath += "." + fcda.DAName
		}
		m.DOPath = doPath
		def.Members = append(def.Members, m)
	}
	return def
}

// expandReport returns the instances of an SCL ReportControl: with
// indexed, instances named after the control block with a two-digit
// suffix from 01 up to RptEnabled max (at most 99); without, one instance
// named as the control block (IEC 61850-8-1 §17.1.2 and §17.1.3.2,
// IEC 61850-6 §9.3.8). Each instance counts one node of budget.
func expandReport(rpt *scl.ReportControl, budget *Budget) ([]ReportDef, error) {
	base := convertReport(rpt)
	n := 1
	if rpt.Indexed {
		n = int(min(max(rpt.MaxInstances, 1), 99))
	}
	for range n {
		if err := budget.take(); err != nil {
			return nil, err
		}
	}
	if !rpt.Indexed {
		return []ReportDef{base}, nil
	}
	out := make([]ReportDef, n)
	for i := range out {
		out[i] = base
		out[i].Name = fmt.Sprintf("%s%02d", rpt.Name, i+1)
	}
	return out, nil
}

// convertLog maps an SCL LogControl onto an LCB definition. The log is
// "<prefix><lnClass><lnInst>" (default LLN0) in LD ldInst (default the LD
// of the control block) (IEC 61850-6 §9.3.9 Table 26). LogLD holds the LD
// instance until standardDomainNames maps it to the domain name.
func convertLog(lg *scl.Log, ldInst string) LogDef {
	def := LogDef{
		Name:       lg.Name,
		LogName:    lg.LogName,
		LogLD:      lg.LDInst,
		DatSet:     lg.DatSet,
		IntgPd:     lg.IntgPd,
		LogEna:     lg.LogEna,
		ReasonCode: lg.ReasonCode,
		TrgOps: TrgOpsDef{
			Dchg:   lg.TrgOps.Dchg,
			Qchg:   lg.TrgOps.Qchg,
			Dupd:   lg.TrgOps.Dupd,
			Period: lg.TrgOps.Period,
			GI:     lg.TrgOps.GI,
		},
	}
	if def.LogLD == "" {
		def.LogLD = ldInst
	}
	lnClass := lg.LNClass
	if lnClass == "" {
		lnClass = "LLN0"
	}
	def.LogLN = lg.Prefix + lnClass + lg.LNInst
	if def.LogName == "" {
		// Without a configured log name the default journal is
		// GeneralLog (IEC 61850-8-1 §17.3.3.3.2).
		def.LogName = "GeneralLog"
	}
	return def
}

func convertReport(rpt *scl.ReportControl) ReportDef {
	def := ReportDef{
		Name:     rpt.Name,
		RptID:    rpt.RptID,
		DatSet:   rpt.DatSet,
		ConfRev:  rpt.ConfRev,
		Buffered: rpt.Buffered,
		BufTime:  rpt.BufTime,
		IntgPd:   rpt.IntgPd,
		TrgOps: TrgOpsDef{
			Dchg:   rpt.TrgOps.Dchg,
			Qchg:   rpt.TrgOps.Qchg,
			Dupd:   rpt.TrgOps.Dupd,
			Period: rpt.TrgOps.Period,
			GI:     rpt.TrgOps.GI,
		},
		OptFlds: OptFieldsDef{
			SeqNum:     rpt.OptFields.SeqNum,
			TimeStamp:  rpt.OptFields.TimeStamp,
			DataSet:    rpt.OptFields.DataSet,
			ReasonCode: rpt.OptFields.ReasonCode,
			DataRef:    rpt.OptFields.DataRef,
			EntryID:    rpt.OptFields.EntryID,
			ConfigRef:  rpt.OptFields.ConfigRef,
			BufOvfl:    rpt.OptFields.BufOvfl,
		},
	}
	return def
}
