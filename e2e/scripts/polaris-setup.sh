#!/bin/sh
# Creates the Polaris catalog backed by SeaweedFS and grants the root principal data-plane access.
set -eu
apk add --no-cache jq >/dev/null

API=http://polaris:8181
BASE_LOCATION="s3://${S3_BUCKET}/${CATALOG_NAME}"

TOKEN=$(curl --fail-with-body -sS -X POST "$API/api/catalog/v1/oauth/tokens" \
  -d "grant_type=client_credentials&client_id=${CLIENT_ID}&client_secret=${CLIENT_SECRET}&scope=PRINCIPAL_ROLE:ALL" | jq -r .access_token)

mgmt() { # method path body
  curl --fail-with-body -sS -X "$1" "$API/api/management/v1$2" \
    -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -H 'Polaris-Realm: POLARIS' -d "$3"
  echo
}

if ! curl -sf "$API/api/management/v1/catalogs/${CATALOG_NAME}" -H "Authorization: Bearer $TOKEN" >/dev/null; then
  mgmt POST /catalogs "{
    \"catalog\": {
      \"name\": \"${CATALOG_NAME}\", \"type\": \"INTERNAL\", \"readOnly\": false,
      \"properties\": {\"default-base-location\": \"${BASE_LOCATION}\"},
      \"storageConfigInfo\": {
        \"storageType\": \"S3\", \"allowedLocations\": [\"${BASE_LOCATION}\"],
        \"endpoint\": \"${S3_PUBLIC_ENDPOINT}\", \"endpointInternal\": \"http://seaweedfs:8333\",
        \"pathStyleAccess\": true, \"region\": \"${S3_REGION}\", \"stsUnavailable\": true
      }
    }
  }"
  mgmt POST /principal-roles '{"principalRole": {"name": "e2e_role"}}'
  mgmt POST "/catalogs/${CATALOG_NAME}/catalog-roles" '{"catalogRole": {"name": "e2e_catalog_role"}}'
  mgmt PUT "/catalogs/${CATALOG_NAME}/catalog-roles/e2e_catalog_role/grants" '{"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}'
  mgmt PUT "/principal-roles/e2e_role/catalog-roles/${CATALOG_NAME}" '{"catalogRole": {"name": "e2e_catalog_role"}}'
  mgmt PUT /principals/root/principal-roles '{"principalRole": {"name": "e2e_role"}}'
fi
echo "Polaris catalog '${CATALOG_NAME}' ready at ${BASE_LOCATION}"
touch /tmp/polaris-setup-done
exec tail -f /dev/null
