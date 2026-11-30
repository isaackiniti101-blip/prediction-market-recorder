@description('Azure region for this collector replica')
param location string

@description('Short globally reusable deployment prefix')
param prefix string

@description('Public container image containing the Rika recorder')
param containerImage string

@description('Existing Key Vault secret URI without a version or api-version query')
param runtimeSecretUri string
@description('Existing regional user-assigned identity resource ID')
param identityResourceId string

@description('Existing regional user-assigned identity client ID')
param identityClientId string

@description('Existing regional user-assigned identity principal ID')
param identityPrincipalId string

@description('Shard workers started concurrently on this host')
@minValue(1)
@maxValue(32)
param shardCount int = 4

@description('Global market cap partitioned across all shards')
@minValue(1)
param marketLimit int = 200

@description('Regional replica label retained on every event')
param replicaId string

@description('VM size with local temporary storage')
param vmSize string = 'Standard_D2ds_v5'

@description('Linux administrator name; no inbound NSG rule is created')
param adminUsername string = 'rikaadmin'

@description('SSH public key required by Azure VM provisioning')
param sshPublicKey string

var compactLocation = replace(toLower(location), ' ', '')
var baseName = '${prefix}-${compactLocation}'

var keyVaultDnsSuffix = environment().suffixes.keyvaultDns
var keyVaultAudienceHost = startsWith(keyVaultDnsSuffix, '.') ? substring(keyVaultDnsSuffix, 1) : keyVaultDnsSuffix
var keyVaultAudience = 'https://${keyVaultAudienceHost}'
var cloudInitTemplate = loadTextContent('collector-region.cloud-init.yaml')
var cloudInitIdentity = replace(cloudInitTemplate, '__CLIENT_ID_B64__', base64(identityClientId))
var cloudInitVaultAudience = replace(cloudInitIdentity, '__KEY_VAULT_AUDIENCE_B64__', base64(keyVaultAudience))
var cloudInitSecret = replace(cloudInitVaultAudience, '__RUNTIME_SECRET_URI_B64__', base64(runtimeSecretUri))
var cloudInitImage = replace(cloudInitSecret, '__CONTAINER_IMAGE_B64__', base64(containerImage))
var cloudInitRegion = replace(cloudInitImage, '__REGION_B64__', base64(compactLocation))
var cloudInitReplica = replace(cloudInitRegion, '__REPLICA_ID_B64__', base64(replicaId))
var cloudInitBaseName = replace(cloudInitReplica, '__BASE_NAME_B64__', base64(baseName))
var cloudInitShardCount = replace(cloudInitBaseName, '__SHARD_COUNT__', string(shardCount))
var cloudInit = replace(cloudInitShardCount, '__MARKET_LIMIT__', string(marketLimit))

resource vnet 'Microsoft.Network/virtualNetworks@2023-11-01' = {
  name: '${baseName}-vnet'
  location: location
  properties: {
    addressSpace: {
      addressPrefixes: [
        '10.42.0.0/16'
      ]
    }
    subnets: [
      {
        name: 'collectors'
        properties: {
          addressPrefix: '10.42.1.0/24'
          networkSecurityGroup: {
            id: nsg.id
          }
        }
      }
    ]
  }
}

resource nsg 'Microsoft.Network/networkSecurityGroups@2023-11-01' = {
  name: '${baseName}-nsg'
  location: location
  properties: {
    securityRules: []
  }
}

resource publicIp 'Microsoft.Network/publicIPAddresses@2023-11-01' = {
  name: '${baseName}-pip'
  location: location
  sku: {
    name: 'Standard'
  }
  properties: {
    publicIPAllocationMethod: 'Static'
    publicIPAddressVersion: 'IPv4'
  }
}

resource nic 'Microsoft.Network/networkInterfaces@2023-11-01' = {
  name: '${baseName}-nic'
  location: location
  properties: {
    ipConfigurations: [
      {
        name: 'primary'
        properties: {
          primary: true
          privateIPAllocationMethod: 'Dynamic'
          subnet: {
            id: vnet.properties.subnets[0].id
          }
          publicIPAddress: {
            id: publicIp.id
          }
        }
      }
    ]
  }
}

resource vm 'Microsoft.Compute/virtualMachines@2024-03-01' = {
  name: '${baseName}-vm'
  location: location
  identity: {
    type: 'UserAssigned'
    userAssignedIdentities: {
      '${identityResourceId}': {}
    }
  }
  properties: {
    hardwareProfile: {
      vmSize: vmSize
    }
    networkProfile: {
      networkInterfaces: [
        {
          id: nic.id
          properties: {
            primary: true
          }
        }
      ]
    }
    osProfile: {
      computerName: take('${prefix}-${compactLocation}', 15)
      adminUsername: adminUsername
      customData: base64(cloudInit)
      linuxConfiguration: {
        disablePasswordAuthentication: true
        provisionVMAgent: true
        ssh: {
          publicKeys: [
            {
              path: '/home/${adminUsername}/.ssh/authorized_keys'
              keyData: sshPublicKey
            }
          ]
        }
      }
    }
    storageProfile: {
      imageReference: {
        publisher: 'Canonical'
        offer: 'ubuntu-24_04-lts'
        sku: 'server'
        version: 'latest'
      }
      osDisk: {
        createOption: 'FromImage'
        managedDisk: {
          storageAccountType: 'Premium_LRS'
        }
        diskSizeGB: 64
        deleteOption: 'Delete'
      }
    }
    diagnosticsProfile: {
      bootDiagnostics: {
        enabled: true
      }
    }
  }
}

output principalId string = identityPrincipalId
output clientId string = identityClientId
output vmId string = vm.id
output publicIp string = publicIp.properties.ipAddress
output region string = compactLocation
