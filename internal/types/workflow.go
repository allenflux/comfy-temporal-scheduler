package types

import (
	"fmt"
	"strings"
)

type WorkflowType string

//const (
//	WorkflowTypeWanT2V    WorkflowType = "wan_t2v"
//	WorkflowTypeWanI2V    WorkflowType = "wan_i2v"
//	WorkflowTypeFluxPulid WorkflowType = "flux_pulid"
//	WorkflowTypePonyXL    WorkflowType = "ponyxl"
//	WorkflowTypeFaceSwap  WorkflowType = "face_swap"
//	WorkflowTypeGeneric   WorkflowType = "generic"
//)
//
//var SupportedWorkflowTypes = map[WorkflowType]struct{}{
//	WorkflowTypeWanT2V:    {},
//	WorkflowTypeWanI2V:    {},
//	WorkflowTypeFluxPulid: {},
//	WorkflowTypePonyXL:    {},
//	WorkflowTypeFaceSwap:  {},
//	WorkflowTypeGeneric:   {},
//}

//func IsSupportedWorkflowType(t WorkflowType) bool {
//	_, ok := SupportedWorkflowTypes[t]
//	return ok
//}

func ValidateWorkflowType(s string) error {
	t := WorkflowType(strings.TrimSpace(s))
	if t == "" {
		return fmt.Errorf("workflow_type is required")
	}
	//if !IsSupportedWorkflowType(t) {
	//	return fmt.Errorf("unsupported workflow_type=%q, supported=%s", s, strings.Join(ListSupportedWorkflowTypes(), ","))
	//}
	return nil
}

//func ListSupportedWorkflowTypes() []string {
//	out := make([]string, 0, len(SupportedWorkflowTypes))
//	for t := range SupportedWorkflowTypes {
//		out = append(out, string(t))
//	}
//	sort.Strings(out)
//	return out
//}
