package metrics

import (
	"context"
	"encoding/csv"
	"errors"
	"os/exec"
	"strconv"
	"strings"
)

type GPUMetrics struct {
	TotalVRAMMB int
	UsedVRAMMB  int
	FreeVRAMMB  int
}

func ReadFirstGPU(ctx context.Context) (GPUMetrics, error) {
	cmd := exec.CommandContext(ctx, "nvidia-smi", "--query-gpu=memory.total,memory.used,memory.free", "--format=csv,noheader,nounits")
	out, err := cmd.Output()
	if err != nil {
		return GPUMetrics{}, err
	}
	r := csv.NewReader(strings.NewReader(string(out)))
	records, err := r.ReadAll()
	if err != nil || len(records) == 0 || len(records[0]) < 3 {
		return GPUMetrics{}, errors.New("unexpected nvidia-smi output")
	}
	total, _ := strconv.Atoi(strings.TrimSpace(records[0][0]))
	used, _ := strconv.Atoi(strings.TrimSpace(records[0][1]))
	free, _ := strconv.Atoi(strings.TrimSpace(records[0][2]))
	return GPUMetrics{TotalVRAMMB: total, UsedVRAMMB: used, FreeVRAMMB: free}, nil
}
