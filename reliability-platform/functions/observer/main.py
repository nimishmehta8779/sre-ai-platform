"""
Observability Engine
Fetches metrics from Cloud Monitoring for all discovered services.
Computes SLIs, detects incidents, and stores results in BigQuery.

Triggered: Every 10 minutes via Cloud Scheduler
"""

import os
import asyncio
import uuid
from datetime import datetime, timedelta
from typing import List, Dict, Optional
from concurrent.futures import ThreadPoolExecutor
import functions_framework
from google.cloud import monitoring_v3
from google.cloud import bigquery


PROJECT_ID = os.environ.get("GCP_PROJECT")
DATASET_ID = "reliability"
WINDOW_MINUTES = 10  # Analysis window


class MetricsCollector:
    """Collects metrics from Cloud Monitoring."""
    
    def __init__(self, project_id: str):
        self.project_id = project_id
        self.project_name = f"projects/{project_id}"
        self.client = monitoring_v3.MetricServiceClient()
        
    def get_time_interval(self, minutes: int = WINDOW_MINUTES):
        """Creates a time interval for the last N minutes."""
        now = datetime.utcnow()
        end_time = now
        start_time = now - timedelta(minutes=minutes)
        
        return monitoring_v3.TimeInterval({
            "end_time": {"seconds": int(end_time.timestamp())},
            "start_time": {"seconds": int(start_time.timestamp())}
        })
    
    def fetch_request_count(self, service_name: str, service_type: str, region: str) -> int:
        """Fetches total request count for a service."""
        try:
            metric_filter = self._build_metric_filter(service_type, service_name, region, "request_count")
            if not metric_filter:
                return 0
            
            interval = self.get_time_interval()
            
            results = self.client.list_time_series(
                request={
                    "name": self.project_name,
                    "filter": metric_filter,
                    "interval": interval,
                    "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
                    "aggregation": {
                        "alignment_period": {"seconds": WINDOW_MINUTES * 60},
                        "per_series_aligner": monitoring_v3.Aggregation.Aligner.ALIGN_SUM,
                        "cross_series_reducer": monitoring_v3.Aggregation.Reducer.REDUCE_SUM
                    }
                }
            )
            
            total = 0
            for result in results:
                for point in result.points:
                    total += point.value.int64_value or point.value.double_value or 0
            
            return int(total)
            
        except Exception as e:
            print(f"Error fetching request count for {service_name}: {e}")
            return 0
    
    def fetch_error_count(self, service_name: str, service_type: str, region: str) -> int:
        """Fetches 5xx error count for a service."""
        try:
            metric_filter = self._build_metric_filter(service_type, service_name, region, "request_count", error_filter=True)
            if not metric_filter:
                return 0
            
            interval = self.get_time_interval()
            
            results = self.client.list_time_series(
                request={
                    "name": self.project_name,
                    "filter": metric_filter,
                    "interval": interval,
                    "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
                    "aggregation": {
                        "alignment_period": {"seconds": WINDOW_MINUTES * 60},
                        "per_series_aligner": monitoring_v3.Aggregation.Aligner.ALIGN_SUM,
                        "cross_series_reducer": monitoring_v3.Aggregation.Reducer.REDUCE_SUM
                    }
                }
            )
            
            total = 0
            for result in results:
                for point in result.points:
                    total += point.value.int64_value or point.value.double_value or 0
            
            return int(total)
            
        except Exception as e:
            print(f"Error fetching error count for {service_name}: {e}")
            return 0
    
    def fetch_latency_percentiles(self, service_name: str, service_type: str, region: str) -> Dict[str, float]:
        """Fetches latency percentiles (p50, p95, p99)."""
        try:
            metric_filter = self._build_metric_filter(service_type, service_name, region, "request_latencies")
            if not metric_filter:
                return {"p50": 0.0, "p95": 0.0, "p99": 0.0}
            
            interval = self.get_time_interval()
            
            results = self.client.list_time_series(
                request={
                    "name": self.project_name,
                    "filter": metric_filter,
                    "interval": interval,
                    "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
                    "aggregation": {
                        "alignment_period": {"seconds": WINDOW_MINUTES * 60},
                        "per_series_aligner": monitoring_v3.Aggregation.Aligner.ALIGN_DELTA,
                    }
                }
            )
            
            # Extract distribution values
            for result in results:
                for point in result.points:
                    if hasattr(point.value, 'distribution_value'):
                        dist = point.value.distribution_value
                        # Approximate percentiles from distribution
                        # This is simplified - in production, use proper percentile calculation
                        mean = dist.mean
                        return {
                            "p50": mean,
                            "p95": mean * 1.5,  # Approximation
                            "p99": mean * 2.0   # Approximation
                        }
            
            return {"p50": 0.0, "p95": 0.0, "p99": 0.0}
            
        except Exception as e:
            print(f"Error fetching latency for {service_name}: {e}")
            return {"p50": 0.0, "p95": 0.0, "p99": 0.0}
    
    def _build_metric_filter(self, service_type: str, service_name: str, region: str, 
                            metric_name: str, error_filter: bool = False) -> Optional[str]:
        """Builds metric filter based on service type."""
        
        # Extract basename for monitoring labels
        basename = service_name.split("/")[-1]
        
        if service_type == "cloud_run":
            base_filter = (
                f'metric.type="run.googleapis.com/{metric_name}" '
                f'AND resource.type="cloud_run_revision" '
                f'AND resource.labels.service_name="{basename}"'
            )
            if error_filter:
                base_filter += ' AND metric.labels.response_code_class="5xx"'
            return base_filter
            
        elif service_type == "cloud_function":
            base_filter = (
                f'metric.type="cloudfunctions.googleapis.com/function/{metric_name}" '
                f'AND resource.type="cloud_function" '
                f'AND resource.labels.function_name="{basename}"'
            )
            if error_filter:
                base_filter += ' AND metric.labels.status=~"5.."'
            return base_filter
            
        elif service_type == "gke_cluster":
            # GKE System Metrics
            metric_path = "kubernetes.io/container/cpu/request_utilization" if metric_name == "request_count" else "kubernetes.io/container/memory/request_utilization"
            return f'metric.type="{metric_path}" AND resource.type="k8s_container" AND resource.labels.cluster_name="{basename}"'
            
        elif service_type == "gce_instance":
            # VM Infrastructure Metrics
            metric_path = "compute.googleapis.com/instance/cpu/utilization" if metric_name == "request_count" else "compute.googleapis.com/instance/disk/write_bytes_count"
            return f'metric.type="{metric_path}" AND resource.type="gce_instance" AND resource.labels.instance_id="{basename}"'
            
        elif service_type == "cloud_sql":
            # SQL Performance Metrics
            metric_path = "cloudsql.googleapis.com/database/cpu/utilization" if metric_name == "request_count" else "cloudsql.googleapis.com/database/postgresql/transaction_count"
            return f'metric.type="{metric_path}" AND resource.type="cloudsql_database" AND resource.labels.database_id="{basename}"'
            
        return None


class SLIComputer:
    """Computes SLIs from raw metrics."""
    
    @staticmethod
    def compute_availability(total_requests: int, error_count: int) -> float:
        """Computes availability SLI."""
        if total_requests == 0:
            return 1.0  # No traffic = no errors
        return 1.0 - (error_count / total_requests)
    
    @staticmethod
    def compute_latency_sli(p95_latency: float, threshold_ms: float = 300) -> float:
        """Computes latency SLI (% of requests under threshold)."""
        # Simplified: assumes p95 represents the SLI
        # In reality, you'd need the full distribution
        if p95_latency <= threshold_ms:
            return 0.95  # At least 95% are fast
        else:
            return 0.90  # Degraded
    
    @staticmethod
    def compute_error_budget_burn(availability_sli: float, slo_target: float = 0.999) -> float:
        """Computes error budget burn rate."""
        allowed_error_rate = 1.0 - slo_target
        observed_error_rate = 1.0 - availability_sli
        
        if allowed_error_rate == 0:
            return 0.0
        
        return observed_error_rate / allowed_error_rate


class ObservabilityEngine:
    """Main orchestrator for observability pipeline."""
    
    def __init__(self, project_id: str):
        self.project_id = project_id
        self.bq_client = bigquery.Client(project=project_id)
        self.metrics_collector = MetricsCollector(project_id)
        self.sli_computer = SLIComputer()
        
    async def process_all_services(self):
        """Processes all services in parallel using asyncio."""
        services = self._fetch_active_services()
        
        if not services:
            print("No active services found")
            return
        
        print(f"Processing {len(services)} services...")
        
        # Use ThreadPoolExecutor for blocking I/O operations
        with ThreadPoolExecutor(max_workers=10) as executor:
            loop = asyncio.get_event_loop()
            tasks = [
                loop.run_in_executor(executor, self._process_service, service)
                for service in services
            ]
            await asyncio.gather(*tasks)
    
    def _fetch_active_services(self) -> List[Dict]:
        """Fetches active services from BigQuery catalog."""
        query = """
            SELECT service_id, service_name, service_type, region
            FROM `reliability.service_catalog`
            WHERE is_active = TRUE
        """
        
        try:
            results = self.bq_client.query(query).result()
            return [dict(row) for row in results]
        except Exception as e:
            print(f"Error fetching services: {e}")
            return []
    
    def _process_service(self, service: Dict):
        """Processes a single service: fetch metrics, compute SLIs, store results."""
        try:
            service_id = service['service_id']
            service_name = service['service_name']
            service_type = service['service_type']
            region = service['region']
            
            print(f"Processing {service_name} ({service_type})...")
            
            # Fetch metrics
            total_requests = self.metrics_collector.fetch_request_count(service_name, service_type, region)
            error_count = self.metrics_collector.fetch_error_count(service_name, service_type, region)
            latency = self.metrics_collector.fetch_latency_percentiles(service_name, service_type, region)
            
            # Compute SLIs
            availability_sli = self.sli_computer.compute_availability(total_requests, error_count)
            latency_sli = self.sli_computer.compute_latency_sli(latency['p95'])
            burn_rate = self.sli_computer.compute_error_budget_burn(availability_sli)
            
            # Store measurement
            measurement = {
                "measurement_id": str(uuid.uuid4()),
                "service_id": service_id,
                "timestamp": datetime.utcnow().isoformat(),
                "window_seconds": WINDOW_MINUTES * 60,
                "total_requests": total_requests,
                "error_count": error_count,
                "latency_p50_ms": latency['p50'],
                "latency_p95_ms": latency['p95'],
                "latency_p99_ms": latency['p99'],
                "availability_sli": availability_sli,
                "latency_sli": latency_sli,
                "error_budget_burn_rate": burn_rate,
            }
            
            self._store_measurement(measurement)
            
            # Check for incidents
            self._check_incident(service, availability_sli, burn_rate)
            
        except Exception as e:
            print(f"Error processing service {service.get('service_name')}: {e}")
    
    def _store_measurement(self, measurement: Dict):
        """Stores SLI measurement in BigQuery."""
        try:
            table_ref = f"{self.project_id}.{DATASET_ID}.sli_measurements"
            errors = self.bq_client.insert_rows_json(table_ref, [measurement])
            
            if errors:
                print(f"Error storing measurement: {errors}")
                
        except Exception as e:
            print(f"Error storing measurement: {e}")
    
    def _check_incident(self, service: Dict, availability_sli: float, burn_rate: float):
        """Checks if service is in incident state and manages incident lifecycle."""
        # Incident criteria: burn rate > 10x OR availability < 99%
        is_violation = burn_rate > 10.0 or availability_sli < 0.99
        
        # Check for active incident
        active_incident = self._get_active_incident(service['service_id'])
        
        if is_violation and not active_incident:
            self._open_incident(service, availability_sli, burn_rate)
        elif not is_violation and active_incident:
            self._close_incident(active_incident['incident_id'])
    
    def _get_active_incident(self, service_id: str) -> Optional[Dict]:
        """Gets active incident for a service."""
        query = f"""
            SELECT incident_id, start_time
            FROM `reliability.incidents`
            WHERE service_id = '{service_id}' AND is_active = TRUE
            ORDER BY start_time DESC
            LIMIT 1
        """
        
        try:
            results = self.bq_client.query(query).result()
            for row in results:
                return dict(row)
        except Exception as e:
            print(f"Error checking active incident: {e}")
        
        return None
    
    def _open_incident(self, service: Dict, availability_sli: float, burn_rate: float):
        """Opens a new incident."""
        incident = {
            "incident_id": str(uuid.uuid4()),
            "service_id": service['service_id'],
            "service_name": service['service_name'],
            "start_time": datetime.utcnow().isoformat(),
            "end_time": None,
            "duration_seconds": None,
            "severity": "CRITICAL" if burn_rate > 50 else "WARNING",
            "incident_type": "availability",
            "trigger_metric": "error_budget_burn_rate",
            "trigger_value": burn_rate,
            "threshold_value": 10.0,
            "is_active": True
        }
        
        try:
            table_ref = f"{self.project_id}.{DATASET_ID}.incidents"
            self.bq_client.insert_rows_json(table_ref, [incident])
            print(f"Opened incident for {service['service_name']}")
        except Exception as e:
            print(f"Error opening incident: {e}")
    
    def _close_incident(self, incident_id: str):
        """Closes an active incident."""
        now = datetime.utcnow().isoformat()
        
        query = f"""
            UPDATE `reliability.incidents`
            SET end_time = TIMESTAMP('{now}'),
                duration_seconds = TIMESTAMP_DIFF(TIMESTAMP('{now}'), start_time, SECOND),
                is_active = FALSE,
                resolved_at = TIMESTAMP('{now}')
            WHERE incident_id = '{incident_id}'
        """
        
        try:
            self.bq_client.query(query).result()
            print(f"Closed incident {incident_id}")
        except Exception as e:
            print(f"Error closing incident: {e}")


@functions_framework.http
def observe_services(request):
    """HTTP Cloud Function entry point."""
    try:
        engine = ObservabilityEngine(PROJECT_ID)
        
        # Run async processing
        asyncio.run(engine.process_all_services())
        
        return {"status": "success"}, 200
        
    except Exception as e:
        print(f"Observation failed: {e}")
        return {"status": "error", "message": str(e)}, 500
