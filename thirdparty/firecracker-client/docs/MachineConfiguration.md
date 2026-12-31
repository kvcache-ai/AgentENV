# MachineConfiguration

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**cpu_template** | Option<[**models::CpuTemplate**](CpuTemplate.md)> |  | [optional]
**smt** | Option<**bool**> | Flag for enabling/disabling simultaneous multithreading. Can be enabled only on x86. | [optional][default to false]
**mem_size_mib** | **i32** | Memory size of VM | 
**track_dirty_pages** | Option<**bool**> | Enable dirty page tracking. If this is enabled, then incremental guest memory snapshots can be created. These belong to diff snapshots, which contain, besides the microVM state, pages dirtied since the current baseline, including pages marked dirty by emulated devices. Saving a native memory snapshot or clearing dirty records advances the baseline; saving only VM state does not. Full snapshots each contain a full copy of the guest memory. | [optional][default to false]
**vcpu_count** | **i32** | Number of vCPUs (either 1 or an even number) | 
**huge_pages** | Option<**HugePages**> | Which huge pages configuration should be used to back guest memory. \"None\" uses regular 4K pages. \"Transparent\" enables THP via madvise(MADV_HUGEPAGE). \"2M\" uses explicit hugetlbfs 2MB pages. (enum: None, Transparent, 2M) | [optional][default to None]
**pcie_hotplug_ports** | Option<**i32**> | Number of PCIe root ports to create. Each port accepts a single hot-plugged device, so this is the maximum number of devices that can be hot-plugged into the VM. Requires PCI to be enabled with the --enable-pci command line flag. | [optional]
**mem_backend** | Option<[**models::MemoryBackend**](MemoryBackend.md)> |  | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


