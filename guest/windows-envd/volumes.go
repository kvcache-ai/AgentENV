package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"regexp"
	"runtime"
	"time"
)

type volumeMount struct {
	Serial   string `json:"serial"`
	Path     string `json:"path"`
	ReadOnly bool   `json:"readOnly"`
}

var (
	serialPattern = regexp.MustCompile(`^aenv-volume-([0-9]|1[0-5])$`)
	mountPattern  = regexp.MustCompile(`^C:\\AgentENV\\volumes\\[a-zA-Z0-9_-]+(\\[a-zA-Z0-9_-]+)*$`)
)

func mountVolumes(ctx context.Context, mounts []volumeMount) error {
	if len(mounts) == 0 {
		return nil
	}
	if runtime.GOOS != "windows" {
		return fmt.Errorf("NTFS disk mounting requires Windows")
	}
	for _, mount := range mounts {
		if !serialPattern.MatchString(mount.Serial) || !mountPattern.MatchString(mount.Path) {
			return fmt.Errorf("invalid NTFS mount configuration")
		}
	}
	config, err := json.Marshal(mounts)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	script := "$mounts = ConvertFrom-Json '" + string(config) + "'\n" + mountScript
	output, err := exec.CommandContext(ctx, "powershell.exe", powerShellArgs(script)...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("mount volumes: %w: %s", err, output)
	}
	return nil
}

const mountScript = `
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
foreach ($mount in $mounts) {
    $disks = @()
    for ($attempt = 0; $attempt -lt 20; $attempt++) {
        $disks = @(Get-Disk | Where-Object { ("$($_.SerialNumber)").Trim() -eq $mount.serial })
        if ($disks.Count -gt 0) { break }
        Start-Sleep -Milliseconds 500
    }
    if ($disks.Count -ne 1 -or $disks[0].IsBoot -or $disks[0].IsSystem) {
        throw "Missing or invalid volume disk $($mount.serial)"
    }
    $disk = $disks[0]
    if ($disk.IsOffline) { Set-Disk -Number $disk.Number -IsOffline $false }
    $parts = @(Get-Partition -DiskNumber $disk.Number | Where-Object {
        $null -ne (Get-Volume -Partition $_ -ErrorAction SilentlyContinue |
            Where-Object { $_.FileSystem -eq 'NTFS' })
    })
    if ($parts.Count -ne 1) { throw "Expected one NTFS partition for $($mount.serial)" }
    $part = $parts[0]
    $path = $mount.path.TrimEnd('\') + '\'
    if ($part.AccessPaths -contains $path) { continue }
    New-Item -ItemType Directory -Path $mount.path -Force | Out-Null
    Add-PartitionAccessPath -DiskNumber $disk.Number -PartitionNumber $part.PartitionNumber -AccessPath $path
}
`
