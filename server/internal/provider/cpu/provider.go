package cpu

import (
	"vgpu/internal/biz"
	"vgpu/internal/provider/util"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
)

type CPUProvider struct{}

func NewCPUProvider() *CPUProvider {
	return &CPUProvider{}
}

func (c *CPUProvider) GetNodeDevicePluginLabels() (labels.Selector, error) {
	// CPU is available on all nodes, no specific label required
	return labels.Everything(), nil
}

func (c *CPUProvider) GetProvider() string {
	return biz.CPUProvider
}

func (c *CPUProvider) FetchDevices(node *corev1.Node) ([]*util.DeviceInfo, error) {
	// Get CPU capacity from node status
	cpuCapacity := node.Status.Capacity[corev1.ResourceCPU]
	cpuAllocatable := node.Status.Allocatable[corev1.ResourceCPU]

	// Get memory capacity from node status
	memCapacity := node.Status.Capacity[corev1.ResourceMemory]
	memAllocatable := node.Status.Allocatable[corev1.ResourceMemory]

	var deviceInfos []*util.DeviceInfo

	// Add CPU device info
	cpuCores := int32(cpuAllocatable.Value())
	deviceInfos = append(deviceInfos, &util.DeviceInfo{
		ID:      "cpu-" + node.Name,
		AliasId: "cpu-" + node.Name,
		Index:   0,
		Count:   cpuCores,
		Devmem:  0, // CPU doesn't have dedicated memory
		Devcore: cpuCores,
		Type:    biz.CPUProvider,
		Numa:    0,
		Mode:    "",
		Health:  true,
		Driver:  "",
	})

	// Add memory device info (convert to MB)
	memMB := int32(memAllocatable.Value() / (1024 * 1024))
	deviceInfos = append(deviceInfos, &util.DeviceInfo{
		ID:      "memory-" + node.Name,
		AliasId: "memory-" + node.Name,
		Index:   0,
		Count:   memMB,
		Devmem:  memMB,
		Devcore: 0,
		Type:    biz.MemoryProvider,
		Numa:    0,
		Mode:    "",
		Health:  true,
		Driver:  "",
	})

	return deviceInfos, nil
}