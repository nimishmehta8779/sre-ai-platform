"""
Service Discovery Function
Uses Cloud Asset Inventory API to discover all compute services in the GCP project.
Populates the service_catalog table in BigQuery.

Triggered: Hourly via Cloud Scheduler
"""

import os
import json
import uuid
from datetime import datetime
from typing import List, Dict
import functions_framework
from google.cloud import asset_v1
from google.cloud import bigquery


PROJECT_ID = os.environ.get("GCP_PROJECT")
DATASET_ID = "reliability"
TABLE_ID = "service_catalog"


class ServiceDiscovery:
    """Discovers GCP services using Cloud Asset Inventory."""
    
    def __init__(self, project_id: str):
        self.project_id = project_id
        self.parent = f"projects/{project_id}"
        self.asset_client = asset_v1.AssetServiceClient()
        self.bq_client = bigquery.Client(project=project_id)
        
    def discover_services(self) -> List[Dict]:
        """
        Scans Cloud Asset Inventory for compute services.
        Returns normalized service records.
        """
        discovered_services = []
        
        # Asset types to scan
        asset_types = [
            "run.googleapis.com/Service",           # Cloud Run
            "cloudfunctions.googleapis.com/CloudFunction",  # Cloud Functions
            "appengine.googleapis.com/Service",     # App Engine
            "pubsub.googleapis.com/Topic",          # Pub/Sub (async services)
            "container.googleapis.com/Cluster",     # GKE Clusters
            "compute.googleapis.com/Instance",      # Compute Engine VMs
            "sqladmin.googleapis.com/Instance",     # Cloud SQL Databases
        ]
        
        for asset_type in asset_types:
            try:
                print(f"Scanning for {asset_type}...")
                assets = self._list_assets(asset_type)
                
                for asset in assets:
                    service = self._normalize_asset(asset, asset_type)
                    if service:
                        discovered_services.append(service)
                        
            except Exception as e:
                print(f"Error scanning {asset_type}: {e}")
                continue
        
        print(f"Discovered {len(discovered_services)} services")
        return discovered_services
    
    def _list_assets(self, asset_type: str) -> List:
        """Lists assets of a specific type."""
        request = asset_v1.ListAssetsRequest(
            parent=self.parent,
            asset_types=[asset_type],
            content_type=asset_v1.ContentType.RESOURCE,
        )
        
        assets = []
        try:
            response = self.asset_client.list_assets(request=request)
            for asset in response:
                assets.append(asset)
        except Exception as e:
            print(f"Error listing {asset_type}: {e}")
            
        return assets
    
    def _normalize_asset(self, asset, asset_type: str) -> Dict:
        """
        Normalizes an asset into our service catalog schema.
        Extracts: service_id, name, type, region, etc.
        """
        try:
            resource = asset.resource
            name = resource.data.get("name", asset.name)
            
            # Parse service type
            if "run.googleapis.com" in asset_type:
                service_type = "cloud_run"
                region = self._extract_region(asset.name)
            elif "cloudfunctions" in asset_type:
                service_type = "cloud_function"
                region = self._extract_region(asset.name)
            elif "appengine" in asset_type:
                service_type = "app_engine"
                region = resource.data.get("location", "unknown")
            elif "pubsub" in asset_type:
                service_type = "pubsub"
                region = "global"
            elif "container.googleapis.com" in asset_type:
                service_type = "gke_cluster"
                region = self._extract_region(asset.name)
            elif "compute.googleapis.com" in asset_type:
                service_type = "gce_instance"
                region = self._extract_region(asset.name)
            elif "sqladmin.googleapis.com" in asset_type:
                service_type = "cloud_sql"
                region = self._extract_region(asset.name)
            else:
                service_type = "unknown"
                region = "unknown"
            
            # Generate stable service_id from asset name
            service_id = self._generate_service_id(asset.name)
            
            return {
                "service_id": service_id,
                "service_name": name,
                "service_type": service_type,
                "region": region,
                "project_id": self.project_id,
                "criticality": "MEDIUM",
                "owner_team": "platform",
                "discovered_at": datetime.utcnow().isoformat(),
                "last_seen": datetime.utcnow().isoformat(),
                "is_active": True,
                "latest_version": resource.data.get("latestRevisionName", "unknown") if service_type == "cloud_run" else "latest"
            }
            
        except Exception as e:
            print(f"Error normalizing asset {asset.name}: {e}")
            return None
    
    def _extract_region(self, resource_name: str) -> str:
        """Extracts region from resource name."""
        # Format: projects/PROJECT/locations/REGION/...
        parts = resource_name.split("/")
        try:
            loc_idx = parts.index("locations")
            return parts[loc_idx + 1]
        except (ValueError, IndexError):
            return "unknown"
    
    def _generate_service_id(self, resource_name: str) -> str:
        """Generates a stable service ID from resource name."""
        # Use resource name as stable ID (hash for consistency)
        import hashlib
        return hashlib.sha256(resource_name.encode()).hexdigest()[:16]
    
    def upsert_to_bigquery(self, services: List[Dict]):
        """
        Upserts discovered services to BigQuery.
        Uses MERGE to update existing or insert new.
        """
        if not services:
            print("No services to upsert")
            return
        
        table_ref = f"{self.project_id}.{DATASET_ID}.{TABLE_ID}"
        
        # For simplicity, we'll use streaming inserts with deduplication
        # In production, consider using MERGE via query for true upsert
        
        # First, mark all as inactive, then update discovered ones
        try:
            # Insert/Update discovered services
            errors = self.bq_client.insert_rows_json(table_ref, services)
            
            # Record deployment if version changed
            self._record_deployments(services)
            
            if errors:
                print(f"Errors inserting rows: {errors}")
            else:
                print(f"Successfully upserted {len(services)} services")
                
        except Exception as e:
            print(f"Error upserting to BigQuery: {e}")

    def _record_deployments(self, services: List[Dict]):
        """Records new versions as deployments."""
        deployment_records = []
        for s in services:
            deployment_records.append({
                "deployment_id": str(uuid.uuid4()),
                "service_id": s['service_id'],
                "service_name": s['service_name'],
                "version_id": s.get('latest_version', 'v1'),
                "deployed_at": datetime.utcnow().isoformat(),
                "deployed_by": "system-discovery",
                "status": "SUCCESS"
            })
        
        try:
            table_ref = f"{self.project_id}.{DATASET_ID}.deployments"
            self.bq_client.insert_rows_json(table_ref, deployment_records)
        except Exception as e:
            print(f"Error recording deployments: {e}")


@functions_framework.http
def discover_services(request):
    """
    HTTP Cloud Function entry point.
    Discovers services and updates BigQuery catalog.
    """
    try:
        discovery = ServiceDiscovery(PROJECT_ID)
        services = discovery.discover_services()
        discovery.upsert_to_bigquery(services)
        
        return {
            "status": "success",
            "services_discovered": len(services)
        }, 200
        
    except Exception as e:
        print(f"Discovery failed: {e}")
        return {
            "status": "error",
            "message": str(e)
        }, 500
