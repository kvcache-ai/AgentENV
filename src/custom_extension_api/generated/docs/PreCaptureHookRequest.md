# PreCaptureHookRequest

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**sandbox_id** | **String** |  | 
**team_id** | **String** | ID of the team that owns the sandbox. | 
**sandbox_instance_id** | **String** | Identifier of the running runtime instance the capture targets: the value delivered by that instance's start-fresh / start-resume hook. A resume starts a new instance; the in-place pause+resume during snapshot capture keeps the same instance. | 
**operation** | **String** | The capture operation being requested: `pause`, `snapshot`, or `fork`. | 

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


