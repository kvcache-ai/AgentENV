# SnapshotLoadParams

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**enable_diff_snapshots** | Option<**bool**> | (Deprecated) Enable dirty page tracking to improve space efficiency of diff snapshots | [optional]
**track_dirty_pages** | Option<**bool**> | Enable dirty page tracking to improve space efficiency of diff snapshots | [optional]
**mem_file_path** | Option<**String**> | Path to the file that contains the guest memory to be loaded. It is only allowed if `mem_backend` is not present. This parameter has been deprecated and it will be removed in future Firecracker release. | [optional]
**mem_backend** | Option<[**models::MemoryBackend**](MemoryBackend.md)> |  | [optional]
**snapshot_path** | **String** | Path to the file that contains the microVM state to be loaded. | 
**resume_vm** | Option<**bool**> | When set to true, the vm is also resumed if the snapshot load is successful. | [optional]
**network_overrides** | Option<[**Vec<models::NetworkOverride>**](NetworkOverride.md)> | Network host device names to override | [optional]
**vsock_override** | Option<[**models::VsockOverride**](VsockOverride.md)> |  | [optional]
**drive_overrides** | Option<[**Vec<models::DriveOverride>**](DriveOverride.md)> | Block device backing files to override. vhost-user block devices do not support snapshots, so they cannot be overridden. | [optional]
**pmem_overrides** | Option<[**Vec<models::PmemOverride>**](PmemOverride.md)> | Pmem device backing files to override | [optional]
**clock_realtime** | Option<**bool**> | [x86_64 only] When set to true, passes KVM_CLOCK_REALTIME to KVM_SET_CLOCK on restore, advancing kvmclock by the wall-clock time elapsed since the snapshot was taken. When false (default), kvmclock resumes from where it was at snapshot time. This option may be extended to other clock sources and CPU architectures in the future. | [optional]
**huge_pages** | Option<**HugePages**> | Selects the huge pages configuration for the restored microVM. Snapshot reuses the value serialized in the snapshot and is the default when this field is omitted; None uses the host's default memory-mapping behavior. Explicit hugetlbfs (`2M`) pages require the `Uffd` or `SharedMemfd` memory backend. With either of them, the effectiveness of transparent huge pages may be limited. (enum: Snapshot, None, Transparent, 2M) | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


