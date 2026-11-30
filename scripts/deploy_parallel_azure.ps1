param(
    [Parameter(Mandatory = $true)][string]$ContainerImage,
    [Parameter(Mandatory = $true)][string]$KeyVaultResourceGroup,
    [Parameter(Mandatory = $true)][string]$KeyVaultName,
    [Parameter(Mandatory = $true)][string]$SshPublicKeyPath,
    [string]$RuntimeSecretName = "rika-runtime-env",
    [string]$Prefix = "rika",
    [string]$DeploymentLocation = "northeurope",
    [int]$ShardCount = 4,
    [int]$MarketLimit = 200,
    [string]$VmSize = "Standard_D2ds_v5"
)

$ErrorActionPreference = "Stop"
$template = (Resolve-Path (Join-Path $PSScriptRoot "..\infra\azure\multi-region.bicep")).Path
$sshKey = (Get-Content -LiteralPath $SshPublicKeyPath -Raw).Trim()
if (-not $sshKey.StartsWith("ssh-")) {
    throw "SshPublicKeyPath must contain an OpenSSH public key"
}

# One subscription deployment launches the North Europe and UK South modules
# concurrently through Azure Resource Manager.
az deployment sub create `
    --name "$Prefix-parallel-regions" `
    --location $DeploymentLocation `
    --template-file $template `
    --parameters `
        "prefix=$Prefix" `
        "containerImage=$ContainerImage" `
        "keyVaultResourceGroup=$KeyVaultResourceGroup" `
        "keyVaultName=$KeyVaultName" `
        "runtimeSecretName=$RuntimeSecretName" `
        "sshPublicKey=$sshKey" `
        "shardCount=$ShardCount" `
        "marketLimit=$MarketLimit" `
        "vmSize=$VmSize"
if ($LASTEXITCODE -ne 0) {
    throw "Parallel Azure regional deployment failed"
}

Write-Output "North Europe (Ireland) and UK South collectors deployed concurrently."
