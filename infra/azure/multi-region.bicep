targetScope = 'subscription'

@description('Deployment prefix')
param prefix string = 'rika'

@description('Public container image containing the Rika recorder')
param containerImage string

@description('Existing Key Vault resource group')
param keyVaultResourceGroup string

@description('Existing Key Vault name')
param keyVaultName string

@description('Existing Key Vault secret containing dotenv runtime configuration')
param runtimeSecretName string = 'rika-runtime-env'

@description('SSH public key required for VM provisioning; NSGs remain inbound-closed')
param sshPublicKey string

@minValue(1)
@maxValue(32)
param shardCount int = 4

@minValue(1)
param marketLimit int = 200

param vmSize string = 'Standard_D2ds_v5'

var irelandLocation = 'northeurope'
var londonLocation = 'uksouth'
var keyVaultDnsSuffix = environment().suffixes.keyvaultDns
var keyVaultDnsHost = startsWith(keyVaultDnsSuffix, '.')
  ? substring(keyVaultDnsSuffix, 1)
  : keyVaultDnsSuffix
var runtimeSecretUri = 'https://${keyVaultName}.${keyVaultDnsHost}/secrets/${runtimeSecretName}'

resource irelandRg 'Microsoft.Resources/resourceGroups@2024-03-01' = {
  name: '${prefix}-northeurope-rg'
  location: irelandLocation
}

resource londonRg 'Microsoft.Resources/resourceGroups@2024-03-01' = {
  name: '${prefix}-uksouth-rg'
  location: londonLocation
}

module irelandIdentity 'collector-identity.bicep' = {
  name: '${prefix}-ireland-identity'
  scope: irelandRg
  params: {
    location: irelandLocation
    prefix: prefix
  }
}

module londonIdentity 'collector-identity.bicep' = {
  name: '${prefix}-london-identity'
  scope: londonRg
  params: {
    location: londonLocation
    prefix: prefix
  }
}

module vaultAccess 'keyvault-access.bicep' = {
  name: '${prefix}-keyvault-access'
  scope: resourceGroup(keyVaultResourceGroup)
  params: {
    keyVaultName: keyVaultName
    principalIds: [
      irelandIdentity.outputs.principalId
      londonIdentity.outputs.principalId
    ]
  }
}

module ireland 'collector-region.bicep' = {
  name: '${prefix}-ireland'
  scope: irelandRg
  params: {
    location: irelandLocation
    prefix: prefix
    containerImage: containerImage
    runtimeSecretUri: runtimeSecretUri
    identityResourceId: irelandIdentity.outputs.resourceId
    identityClientId: irelandIdentity.outputs.clientId
    identityPrincipalId: irelandIdentity.outputs.principalId
    shardCount: shardCount
    marketLimit: marketLimit
    replicaId: 'ireland'
    vmSize: vmSize
    sshPublicKey: sshPublicKey
  }
  dependsOn: [
    vaultAccess
  ]
}

module london 'collector-region.bicep' = {
  name: '${prefix}-london'
  scope: londonRg
  params: {
    location: londonLocation
    prefix: prefix
    containerImage: containerImage
    runtimeSecretUri: runtimeSecretUri
    identityResourceId: londonIdentity.outputs.resourceId
    identityClientId: londonIdentity.outputs.clientId
    identityPrincipalId: londonIdentity.outputs.principalId
    shardCount: shardCount
    marketLimit: marketLimit
    replicaId: 'london'
    vmSize: vmSize
    sshPublicKey: sshPublicKey
  }
  dependsOn: [
    vaultAccess
  ]
}

output irelandVmId string = ireland.outputs.vmId
output irelandPublicIp string = ireland.outputs.publicIp
output londonVmId string = london.outputs.vmId
output londonPublicIp string = london.outputs.publicIp
