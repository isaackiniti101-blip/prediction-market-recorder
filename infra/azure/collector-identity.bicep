targetScope = 'resourceGroup'

@description('Azure region for this collector identity')
param location string

@description('Short globally reusable deployment prefix')
param prefix string

var compactLocation = replace(toLower(location), ' ', '')
var baseName = '${prefix}-${compactLocation}'

resource collectorIdentity 'Microsoft.ManagedIdentity/userAssignedIdentities@2023-01-31' = {
  name: '${baseName}-id'
  location: location
}

output resourceId string = collectorIdentity.id
output clientId string = collectorIdentity.properties.clientId
output principalId string = collectorIdentity.properties.principalId
