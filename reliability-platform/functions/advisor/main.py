"""
Gemini Advisor Function
Uses Vertex AI Gemini-Flash to analyze service reliability and provide recommendations.
Reads SLI data and incidents from BigQuery, generates AI advice.

Triggered: Daily or on-demand via Cloud Scheduler
"""

import os
import json
import uuid
from datetime import datetime, timedelta
from typing import List, Dict, Optional
import functions_framework
import vertexai
from vertexai.generative_models import GenerativeModel
from google.cloud import bigquery


PROJECT_ID = os.environ.get("GCP_PROJECT")
REGION = os.environ.get("GCP_REGION", "us-central1")
DATASET_ID = "reliability"
MODEL_NAME = "gemini-2.5-flash"


class ReliabilityAnalyzer:
    """Analyzes service reliability using Vertex AI Gemini."""
    
    def __init__(self, project_id: str, region: str):
        self.project_id = project_id
        self.region = region
        self.bq_client = bigquery.Client(project=project_id)
        
        # Initialize Vertex AI - use us-central1 for Gemini availability
        vertexai.init(project=project_id, location="us-central1")
        self.model = GenerativeModel(MODEL_NAME)
    
    def analyze_all_services(self):
        """Analyzes all active services and generates recommendations."""
        services = self._fetch_active_services()
        
        if not services:
            print("No services to analyze")
            return
        
        print(f"Analyzing {len(services)} services...")
        
        for service in services:
            try:
                self._analyze_service(service)
            except Exception as e:
                print(f"Error analyzing {service.get('service_name')}: {e}")
    
    def _fetch_active_services(self) -> List[Dict]:
        """Fetches active services from catalog."""
        query = """
            SELECT service_id, service_name, service_type, region
            FROM `reliability.service_catalog`
            WHERE is_active = TRUE
            QUALIFY ROW_NUMBER() OVER(PARTITION BY service_name ORDER BY last_seen DESC) = 1
        """
        
        try:
            results = self.bq_client.query(query).result()
            return [dict(row) for row in results]
        except Exception as e:
            print(f"Error fetching services: {e}")
            return []
    
    def _analyze_service(self, service: Dict):
        """Analyzes a single service and generates recommendations."""
        service_id = service['service_id']
        service_name = service['service_name']
        
        print(f"Analyzing {service_name}...")
        
        # Gather context
        sli_summary = self._get_sli_summary(service_id)
        incidents = self._get_recent_incidents(service_id)
        mttr_stats = self._get_mttr_stats(service_id)
        deployments = self._get_recent_deployments(service_id)
        
        # Skip if no data
        if not sli_summary:
            print(f"No SLI data for {service_name}, skipping")
            return
        
        # Build prompt
        prompt = self._build_prompt(service, sli_summary, incidents, mttr_stats, deployments)
        
        # Call Gemini
        advice = self._call_gemini(prompt)
        
        if advice:
            # Store advice
            self._store_advice(service, advice, sli_summary)
    
    def _get_sli_summary(self, service_id: str) -> Optional[Dict]:
        """Gets aggregated SLI summary for the last 24 hours."""
        query = f"""
            SELECT
                AVG(availability_sli) as avg_availability,
                MIN(availability_sli) as min_availability,
                AVG(latency_p95_ms) as avg_p95_latency,
                MAX(latency_p95_ms) as max_p95_latency,
                AVG(error_budget_burn_rate) as avg_burn_rate,
                MAX(error_budget_burn_rate) as max_burn_rate,
                SUM(total_requests) as total_requests,
                SUM(error_count) as total_errors
            FROM `reliability.sli_measurements`
            WHERE service_id = '{service_id}'
                AND timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
        """
        
        try:
            results = self.bq_client.query(query).result()
            for row in results:
                return dict(row)
        except Exception as e:
            print(f"Error fetching SLI summary: {e}")
        
        return None
    
    def _get_recent_incidents(self, service_id: str) -> List[Dict]:
        """Gets incidents from the last 7 days."""
        query = f"""
            SELECT
                incident_id,
                start_time,
                end_time,
                duration_seconds,
                severity,
                incident_type
            FROM `reliability.incidents`
            WHERE service_id = '{service_id}'
                AND start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
            ORDER BY start_time DESC
            LIMIT 10
        """
        
        try:
            results = self.bq_client.query(query).result()
            return [dict(row) for row in results]
        except Exception as e:
            print(f"Error fetching incidents: {e}")
            return []
    
    def _get_mttr_stats(self, service_id: str) -> Optional[Dict]:
        """Gets MTTR statistics for the service."""
        query = f"""
            SELECT
                mttr_seconds,
                incident_count,
                p95_recovery_seconds
            FROM `reliability.mttr_stats`
            WHERE service_id = '{service_id}'
            ORDER BY calculation_date DESC
            LIMIT 1
        """
        
        try:
            results = self.bq_client.query(query).result()
            for row in results:
                return dict(row)
        except Exception as e:
            print(f"Error fetching MTTR stats: {e}")
        
        return None
    
    def _get_recent_deployments(self, service_id: str) -> List[Dict]:
        """Gets recent deployments from the last 7 days."""
        query = f"""
            SELECT version_id, deployed_at, status
            FROM `reliability.deployments`
            WHERE service_id = '{service_id}'
                AND deployed_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
            ORDER BY deployed_at DESC
            LIMIT 5
        """
        try:
            results = self.bq_client.query(query).result()
            return [dict(row) for row in results]
        except Exception as e:
            print(f"Error fetching deployments: {e}")
            return []

    def _build_prompt(self, service: Dict, sli_summary: Dict, 
                     incidents: List[Dict], mttr_stats: Optional[Dict],
                     deployments: List[Dict]) -> str:
        """Builds a structured prompt for Gemini."""
        
        service_name = service['service_name']
        service_type = service['service_type']
        
        # Format incidents
        incident_summary = []
        for inc in incidents:
            duration = inc.get('duration_seconds', 0)
            incident_summary.append({
                "severity": inc.get('severity'),
                "duration_minutes": round(duration / 60, 2) if duration else "ongoing",
                "type": inc.get('incident_type')
            })
        
        prompt = f"""You are an expert Site Reliability Engineer analyzing the reliability of a GCP service.
Your analysis should be infrastructure-aware (e.g., if it's GKE, consider Pod/Node health; if it's Cloud Run, consider Cold Starts).

SERVICE INFORMATION:
- Name: {service_name}
- Type: {service_type}
- Region: {service.get('region')}

RELIABILITY METRICS (Last 24 Hours):
- Average Availability: {sli_summary.get('avg_availability', 0):.4f} ({sli_summary.get('avg_availability', 0) * 100:.2f}%)
- Minimum Availability: {sli_summary.get('min_availability', 0):.4f}
- SLO Target: 99.9% (0.999)
- Total Requests: {sli_summary.get('total_requests', 0):,}
- Total Errors: {sli_summary.get('total_errors', 0):,}
- Average Error Budget Burn Rate: {sli_summary.get('avg_burn_rate', 0):.2f}x
- Max Error Budget Burn Rate: {sli_summary.get('max_burn_rate', 0):.2f}x
- Average P95 Latency: {sli_summary.get('avg_p95_latency', 0):.2f}ms
- Max P95 Latency: {sli_summary.get('max_p95_latency', 0):.2f}ms

RECENT INCIDENTS (Last 7 Days):
{json.dumps(incident_summary, indent=2) if incident_summary else "No incidents detected"}

MTTR STATISTICS:
{json.dumps(mttr_stats, indent=2, default=str) if mttr_stats else "No MTTR data available"}

RECENT DEPLOYMENTS (Last 7 Days):
{json.dumps([{ 'version': d['version_id'], 'at': d['deployed_at'].isoformat() } for d in deployments], indent=2) if deployments else "No recent deployments detected"}

ANALYSIS TASK:
1. Evaluate the overall reliability status: RELIABLE, AT_RISK, or UNRELIABLE
2. Determine if any reliability drops correlate with recent deployments.
3. Assign a reliability score from 0-100 based on:
   - Availability vs SLO target
   - Error budget burn rate
   - Incident frequency and duration
   - Latency performance
3. Identify the top 3 pain points affecting reliability
4. Provide 3 concrete, actionable recommendations to improve reliability
5. For each recommendation, explain WHY it will help based on the observed data

OUTPUT REQUIREMENTS:
- Return ONLY valid JSON
- No markdown formatting
- Use the exact schema below

REQUIRED JSON SCHEMA:
{{
    "service": "{service_name}",
    "reliability_status": "<RELIABLE|AT_RISK|UNRELIABLE>",
    "reliability_score": <integer 0-100>,
    "pain_points": [
        "<specific pain point 1>",
        "<specific pain point 2>",
        "<specific pain point 3>"
    ],
    "recommendations": [
        {{
            "action": "<specific action to take>",
            "reason": "<why this will improve reliability based on data>",
            "priority": "<HIGH|MEDIUM|LOW>"
        }}
    ]
}}
"""
        
        return prompt
    
    def _call_gemini(self, prompt: str) -> Optional[Dict]:
        """Calls Vertex AI Gemini and returns parsed JSON response."""
        try:
            response = self.model.generate_content(
                prompt,
                generation_config={
                    "response_mime_type": "application/json",
                    "temperature": 0.2,  # Lower temperature for more consistent output
                }
            )
            
            # Parse JSON response
            advice = json.loads(response.text)
            return advice
            
        except json.JSONDecodeError as e:
            print(f"Failed to parse Gemini response as JSON: {e}")
            print(f"Raw response: {response.text}")
            return None
        except Exception as e:
            print(f"Error calling Gemini: {e}")
            return None
    
    def _store_advice(self, service: Dict, advice: Dict, sli_summary: Dict):
        """Stores AI-generated advice in BigQuery."""
        now = datetime.utcnow()
        analysis_start = now - timedelta(hours=24)
        
        record = {
            "advice_id": str(uuid.uuid4()),
            "service_id": service['service_id'],
            "service_name": service['service_name'],
            "analysis_start": analysis_start.isoformat(),
            "analysis_end": now.isoformat(),
            "reliability_status": advice.get('reliability_status'),
            "reliability_score": advice.get('reliability_score'),
            "pain_points": advice.get('pain_points', []),
            "recommendations": advice.get('recommendations', []),
            "gemini_response": json.dumps(advice),
            "model_version": MODEL_NAME,
        }
        
        try:
            table_ref = f"{self.project_id}.{DATASET_ID}.service_advice"
            errors = self.bq_client.insert_rows_json(table_ref, [record])
            
            if errors:
                print(f"Error storing advice: {errors}")
            else:
                print(f"Stored advice for {service['service_name']}: {advice.get('reliability_status')}")
                
        except Exception as e:
            print(f"Error storing advice: {e}")


@functions_framework.http
def generate_advice(request):
    """HTTP Cloud Function entry point."""
    try:
        analyzer = ReliabilityAnalyzer(PROJECT_ID, REGION)
        analyzer.analyze_all_services()
        
        return {"status": "success"}, 200
        
    except Exception as e:
        print(f"Advice generation failed: {e}")
        return {"status": "error", "message": str(e)}, 500
