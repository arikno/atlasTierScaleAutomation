#!/usr/bin/env python3
"""
Atlas Cluster Scale-Up Automation

This script reads clusters from a JSON config file and scales them up to their base tier/IOPS.
The script only checks if IOPS was changed in the last 6 hours:
- If IOPS was changed in last 6 hours:
  * If both tier and IOPS need change → only scale tier (skip IOPS)
  * If only IOPS needs change → do nothing
- If no recent IOPS change → proceed with scale-up (both tier and IOPS if needed)

Requirements:
    pip install requests python-dotenv

Usage:
    python check_and_scale_up.py --project-id PROJECT_ID --public-key KEY --private-key KEY
"""

import argparse
import csv
import json
import os
import sys
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple
import requests
from dotenv import load_dotenv

load_dotenv()


class AtlasAPIClient:
    """Client for interacting with MongoDB Atlas API"""
    
    BASE_URL = "https://cloud.mongodb.com/api/atlas/v1.0"
    
    def __init__(self, public_key: str, private_key: str, org_id: str):
        self.public_key = public_key
        self.private_key = private_key
        self.org_id = org_id
        self.session = requests.Session()
        self.session.auth = requests.auth.HTTPDigestAuth(public_key, private_key)
    
    def _log_request(self, method: str, url: str, headers: Optional[Dict] = None, 
                     params: Optional[Dict] = None, json_data: Optional[Dict] = None):
        """Log API request details"""
        print("\n" + "=" * 80)
        print(f"API REQUEST: {method} {url}")
        print("-" * 80)
        if headers:
            # Don't log auth headers
            safe_headers = {k: v for k, v in headers.items() if k.lower() not in ['authorization']}
            if safe_headers:
                print(f"Headers: {json.dumps(safe_headers, indent=2)}")
        if params:
            print(f"Query Params: {json.dumps(params, indent=2)}")
        if json_data:
            print(f"Request Body: {json.dumps(json_data, indent=2)}")
        print("=" * 80)
    
    def _log_response(self, response: requests.Response):
        """Log API response details"""
        print("\n" + "=" * 80)
        print(f"API RESPONSE: Status {response.status_code}")
        print("-" * 80)
        print(f"Headers: {dict(response.headers)}")
        try:
            response_json = response.json()
            print(f"Response Body: {json.dumps(response_json, indent=2)}")
        except (ValueError, json.JSONDecodeError):
            print(f"Response Body (text): {response.text[:500]}")
        print("=" * 80 + "\n")
    
    def _get(self, endpoint: str, params: Optional[Dict] = None, raise_on_error: bool = True, 
             log_request: bool = True) -> Optional[Dict]:
        url = f"{self.BASE_URL}{endpoint}"
        try:
            if log_request:
                self._log_request("GET", url, params=params)
            response = self.session.get(url, params=params)
            if log_request:
                self._log_response(response)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.HTTPError as e:
            if raise_on_error:
                print(f"HTTP Error for {endpoint}: {e}")
                if hasattr(e, 'response') and e.response is not None and hasattr(e.response, 'text'):
                    print(f"Response: {e.response.text}")
                raise
            return None
        except requests.exceptions.RequestException as e:
            if raise_on_error:
                print(f"Request Error for {endpoint}: {e}")
                raise
            return None
    
    def get_processes(self, project_id: str) -> List[Dict]:
        """Get all processes for a project"""
        response = self._get(f"/groups/{project_id}/processes", raise_on_error=False)
        if not response:
            return []
        return response.get("results", [])
    
    def get_process_measurements(self, project_id: str, process_id: str, measurement_type: str,
                                granularity: str = "PT1H", period: str = "P7D") -> Optional[Dict]:
        """Get process-level measurements"""
        params = {
            'granularity': granularity,
            'period': period,
            'measurementType': measurement_type,
        }
        endpoint = f"/groups/{project_id}/processes/{process_id}/measurements"
        return self._get(endpoint, params=params, raise_on_error=False, log_request=False)
    
    def get_disks(self, project_id: str, process_id: str) -> List[Dict]:
        """Get all disks for a process using v2 API"""
        endpoint = f"/groups/{project_id}/processes/{process_id}/disks"
        # Use v2 API endpoint
        url = f"https://cloud.mongodb.com/api/atlas/v2{endpoint}"
        try:
            # v2 API requires special Accept header
            headers = {"Accept": "application/vnd.atlas.2025-11-02+json"}
            # Don't log metrics API calls
            response = self.session.get(url, headers=headers)
            response.raise_for_status()
            result = response.json()
            return result.get("results", [])
        except requests.exceptions.RequestException:
            return []
    
    def get_disk_measurements(self, project_id: str, process_id: str, partition_name: str,
                             granularity: str = "PT1H", period: str = "P7D") -> Optional[Dict]:
        """Get disk-level measurements using v2 API"""
        params = {
            'granularity': granularity,
            'period': period,
            'measurementTypes': 'DISK_PARTITION_IOPS_TOTAL'
        }
        # Correct endpoint: /disks/{partition}/measurements
        endpoint = f"/groups/{project_id}/processes/{process_id}/disks/{partition_name}/measurements"
        url = f"https://cloud.mongodb.com/api/atlas/v2{endpoint}"
        try:
            headers = {"Accept": "application/vnd.atlas.2025-11-02+json"}
            # Don't log metrics API calls
            response = self.session.get(url, params=params, headers=headers)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.HTTPError:
            return None
        except requests.exceptions.RequestException:
            return None

# Constants
DEFAULT_METRICS_PERIOD = os.getenv("ATLAS_METRICS_PERIOD", "PT30M")
IOPS_WAIT_HOURS = 6
DEFAULT_NODE_COUNT = 3
DEFAULT_DISK_GB = 80
DEFAULT_INSTANCE_SIZE = "M20"

# Tier mapping for calculating next tier up
TIER_MAP = {10: 20, 20: 30, 30: 40, 40: 50, 50: 60, 60: 80, 80: 140, 140: 200}

# Validation constants
MIN_DISK_GB = 10
MAX_DISK_GB = 4096
VALID_TIER_PREFIXES = ["M", "R"]  # M for standard, R for dedicated
MIN_TIER_NUMBER = 10
MAX_TIER_NUMBER = 200


class ScaleUpChecker:
    """Checks scale-up conditions and performs upgrade operations"""
    
    def __init__(self, public_key: str, private_key: str, project_id: str,
                 metrics_period: str = "PT30M"):
        self.project_id = project_id
        # org_id not needed for project-level operations, but API client requires it
        # We'll use an empty string or get it from project if needed
        self.client = AtlasAPIClient(public_key, private_key, org_id="")
        self.metrics_period = metrics_period
        
    def load_tier_specs(self, tier_specs_file: str = "tierConfig.csv") -> Dict:
        """Load tier specifications and thresholds from CSV file"""
        tier_specs = {}
        script_dir = os.path.dirname(os.path.abspath(__file__))
        project_root = os.path.dirname(script_dir)
        tier_file = os.path.join(project_root, tier_specs_file)
        
        try:
            with open(tier_file, 'r', encoding='utf-8') as f:
                try:
                    reader = csv.DictReader(f)
                    if not reader.fieldnames:
                        print(f"Warning: Tier specs file is empty or has no headers: {tier_file}")
                        return tier_specs
                    
                    for raw_row in reader:
                        try:
                            row = {}
                            for key, value in raw_row.items():
                                clean_key = key.strip().lower() if isinstance(key, str) else key
                                if isinstance(value, str):
                                    row[clean_key] = value.strip()
                                else:
                                    row[clean_key] = value
                            tier_name = row.get('tier', '').strip()
                            if tier_name:
                                tier_specs[tier_name] = {
                                    'compare': row.get('compare', '').strip(),
                                    # Absolute capacity limits for the tier
                                    'cpu_limit': float(row.get('cpu', 0) or 0),
                                    'ram_limit_gb': float(row.get('ram', 0) or 0),
                                    'connection_limit': float(row.get('connection', 0) or 0),
                                    'iops_limit': float(row.get('iops', 0) or 0),
                                    # Threshold multipliers / absolute thresholds from the CSV
                                    # cpuTh is an absolute CPU % threshold
                                    'cpu_th': float(row.get('cputh', 0) or 0),
                                    # ramTh/connTh/iopsTh are multipliers of the tier limits
                                    'ram_th': float(row.get('ramth', 0) or 0),
                                    'conn_th': float(row.get('connth', 0) or 0),
                                    'iops_th': float(row.get('iopsth', 0) or 0),
                                    # STD multiplier used for dynamic thresholds: avg + STD * stddev
                                    'std_mult': float(row.get('std', 0) or 0)
                                }
                        except (ValueError, KeyError) as e:
                            print(f"Warning: Error parsing row in tier specs file: {e}")
                            continue
                except csv.Error as e:
                    print(f"Error: CSV parsing error in tier specs file {tier_file}: {e}")
                    return tier_specs
        except FileNotFoundError:
            print(f"Warning: Tier specs file not found: {tier_file}")
        except IOError as e:
            print(f"Error: Could not read tier specs file {tier_file}: {e}")
        except Exception as e:
            print(f"Error: Unexpected error loading tier specs file {tier_file}: {e}")
        
        return tier_specs
    
    def get_cluster_details(self, cluster_name: str) -> Optional[Dict]:
        """Get cluster details - uses v1.5 API for clusters with asymmetric hardware"""
        try:
            # Try v1.5 API first (supports asymmetric hardware like analytics nodes)
            url = f"https://cloud.mongodb.com/api/atlas/v1.5/groups/{self.project_id}/clusters/{cluster_name}"
            response = self.client.session.get(url)
            if response.status_code == 200:
                return response.json()
            elif response.status_code == 400 and "ASYMMETRIC_HARDWARE_INVALID" in response.text:
                # If v1.5 also fails, fall back to v1.0 (shouldn't happen, but just in case)
                print(f"  Warning: v1.5 API request failed, trying v1.0...")
                response = self.client._get(f"/groups/{self.project_id}/clusters/{cluster_name}")
                return response
            else:
                # Log the request/response for debugging
                self.client._log_request("GET", url)
                self.client._log_response(response)
                response.raise_for_status()
                return response.json()
        except requests.exceptions.HTTPError as e:
            print(f"Error getting cluster details: {e}")
            if hasattr(e.response, 'text'):
                print(f"Response: {e.response.text}")
            return None
        except Exception as e:
            print(f"Error getting cluster details: {e}")
            return None
    
    def get_cluster_process(self, cluster_name: str, cluster_info: Dict) -> Optional[Dict]:
        """Get the primary process for a cluster"""
        try:
            processes = self.client.get_processes(self.project_id)
            if not processes:
                return None
            
            # Match processes to cluster using multiple strategies
            mongo_uri = cluster_info.get("mongoURI", "")
            uri_hostnames = set()
            
            if mongo_uri:
                for uri_part in mongo_uri.split(","):
                    if "://" in uri_part:
                        uri_part = uri_part.split("://")[1]
                    if "/?" in uri_part:
                        uri_part = uri_part.split("/?")[0]
                    if ":" in uri_part:
                        uri_hostname = uri_part.split(":")[0]
                        uri_hostnames.add(uri_hostname)
            
            # Normalize cluster name for matching (lowercase, remove special chars)
            cluster_name_lower = cluster_name.lower()
            
            # Find primary process - try multiple matching strategies
            primary_process = None
            candidate_processes = []
            
            for p in processes:
                hostname = p.get("hostname", "")
                user_alias = p.get("userAlias", "")
                replica_set = p.get("replicaSetName", "")
                
                # Strategy 1: Match by mongoURI hostnames
                if hostname in uri_hostnames or (user_alias and user_alias in uri_hostnames):
                    candidate_processes.append(p)
                
                # Strategy 2: Match by cluster name in userAlias (e.g., "cluster3-shard-00-01")
                elif user_alias and cluster_name_lower in user_alias.lower():
                    candidate_processes.append(p)
                
                # Strategy 3: Match by cluster name in replicaSetName (e.g., "cluster3-shard-0")
                elif replica_set and cluster_name_lower in replica_set.lower():
                    candidate_processes.append(p)
            
            # From candidates, prefer REPLICA_PRIMARY
            for p in candidate_processes:
                if p.get("typeName") == "REPLICA_PRIMARY":
                    primary_process = p
                    break
            
            # If no primary found in candidates, use first candidate
            if not primary_process and candidate_processes:
                primary_process = candidate_processes[0]
            
            # Fallback: use any primary from all processes (last resort)
            if not primary_process:
                for p in processes:
                    if p.get("typeName") == "REPLICA_PRIMARY":
                        primary_process = p
                        break
            
            if not primary_process and processes:
                primary_process = processes[0]
            
            return primary_process
        except Exception as e:
            print(f"Error getting processes: {e}")
            return None
    
    def calculate_metric_stats(self, measurement: Dict) -> Dict[str, float]:
        """Calculate max, avg, and std-dev for a single measurement"""
        import math
        data_points = []
        for datapoint in measurement.get("dataPoints", []):
            if datapoint.get("value") is not None:
                data_points.append(datapoint["value"])
        
        if not data_points:
            return {"max": None, "avg": None, "std": None, "count": 0}
        
        n = len(data_points)
        avg = sum(data_points) / n
        # Population standard deviation over the period
        variance = sum((v - avg) ** 2 for v in data_points) / n
        std = math.sqrt(variance)
        
        return {
            "max": round(max(data_points), 2),
            "avg": round(avg, 2),
            "std": round(std, 2),
            "count": n
        }
    
    def calculate_metric_stats_multiple(self, measurements: List[Dict]) -> Dict[str, float]:
        """Calculate max, avg, and std-dev by summing multiple metrics at each timestamp"""
        all_timestamps = set()
        for measurement in measurements:
            for datapoint in measurement.get("dataPoints", []):
                if datapoint.get("timestamp"):
                    all_timestamps.add(datapoint["timestamp"])
        
        if not all_timestamps:
            return {"max": None, "avg": None, "std": None, "count": 0}
        
        timestamp_sums = {}
        for timestamp in all_timestamps:
            timestamp_sums[timestamp] = 0
            for measurement in measurements:
                for datapoint in measurement.get("dataPoints", []):
                    if (datapoint.get("timestamp") == timestamp and 
                        datapoint.get("value") is not None):
                        timestamp_sums[timestamp] += datapoint["value"]
        
        sums = list(timestamp_sums.values())
        if not sums:
            return {"max": None, "avg": None, "std": None, "count": 0}
        
        import math
        n = len(sums)
        avg = sum(sums) / n
        variance = sum((v - avg) ** 2 for v in sums) / n
        std = math.sqrt(variance)
        
        return {
            "max": round(max(sums), 2),
            "avg": round(avg, 2),
            "std": round(std, 2),
            "count": n
        }
    
    def get_cluster_metrics(self, cluster_name: str, cluster_info: Dict, 
                           primary_process: Dict) -> Dict:
        """Get all metrics for a cluster (last 30 minutes only)"""
        metrics = {
            "cpu_max": None,
            "cpu_avg": None,
            "cpu_std": None,
            "memory_max_gb": None,
            "memory_avg_gb": None,
            "memory_std_gb": None,
            "iops_max": None,
            "iops_avg": None,
            "iops_std": None,
            "connections_max": None,
            "connections_avg": None,
            "connections_std": None
        }
        
        process_id = primary_process.get("id")
        if not process_id:
            print(f"  Warning: Primary process has no 'id' field")
            return metrics
        
        try:
            # Get CPU metrics
            cpu_measurements = self.client.get_process_measurements(
                self.project_id, process_id, "CPU_USAGE", 
                granularity="PT1M", period=self.metrics_period
            )
            if cpu_measurements:
                cpu_metric_names = [
                    "SYSTEM_NORMALIZED_CPU_GUEST", "SYSTEM_NORMALIZED_CPU_IOWAIT",
                    "SYSTEM_NORMALIZED_CPU_IRQ", "SYSTEM_NORMALIZED_CPU_KERNEL",
                    "SYSTEM_NORMALIZED_CPU_NICE", "SYSTEM_NORMALIZED_CPU_SOFTIRQ",
                    "SYSTEM_NORMALIZED_CPU_STEAL", "SYSTEM_NORMALIZED_CPU_USER"
                ]
                cpu_metrics_to_sum = [
                    m for m in cpu_measurements.get("measurements", [])
                    if m.get("name") in cpu_metric_names
                ]
                if cpu_metrics_to_sum:
                    stats = self.calculate_metric_stats_multiple(cpu_metrics_to_sum)
                    metrics["cpu_max"] = stats["max"]
                    metrics["cpu_avg"] = stats["avg"]
                    metrics["cpu_std"] = stats["std"]
            
            # Get Memory metrics
            memory_measurements = self.client.get_process_measurements(
                self.project_id, process_id, "MEMORY", 
                granularity="PT1M", period=self.metrics_period
            )
            if memory_measurements:
                for measurement in memory_measurements.get("measurements", []):
                    if measurement.get("name") == "SYSTEM_MEMORY_USED":
                        stats = self.calculate_metric_stats(measurement)
                        if stats["max"] is not None:
                            # Convert KB to GB
                            metrics["memory_max_gb"] = round(stats["max"] / (1024**2), 2)
                            metrics["memory_avg_gb"] = round(stats["avg"] / (1024**2), 2)
                            if stats["std"] is not None:
                                metrics["memory_std_gb"] = round(stats["std"] / (1024**2), 2)
                        break
            
            # Get IOPS metrics
            disks = self.client.get_disks(self.project_id, process_id)
            if disks:
                disk = disks[0]
                partition_name = disk.get("partitionName")
                if partition_name:
                    iops_measurements = self.client.get_disk_measurements(
                        self.project_id, process_id, partition_name,
                        granularity="PT1M", period=self.metrics_period
                    )
                    if iops_measurements:
                        for measurement in iops_measurements.get("measurements", []):
                            if measurement.get("name") == "DISK_PARTITION_IOPS_TOTAL":
                                stats = self.calculate_metric_stats(measurement)
                                metrics["iops_max"] = stats["max"]
                                metrics["iops_avg"] = stats["avg"]
                                metrics["iops_std"] = stats["std"]
                                break
            
            # Get Connections metrics
            op_measurements = self.client.get_process_measurements(
                self.project_id, process_id, "DATABASE_OPERATIONS",
                granularity="PT1M", period=self.metrics_period
            )
            if op_measurements:
                for measurement in op_measurements.get("measurements", []):
                    if measurement.get("name") == "CONNECTIONS":
                        stats = self.calculate_metric_stats(measurement)
                        metrics["connections_max"] = stats["max"]
                        metrics["connections_avg"] = stats["avg"]
                        metrics["connections_std"] = stats["std"]
                        break
        
        except Exception as e:
            print(f"  Warning: Error fetching metrics: {e}")
        
        return metrics
    
    def check_safety_conditions(self, cluster_name: str, tier: str, 
                               metrics: Dict, tier_specs: Dict) -> Tuple[bool, List[str]]:
        """Check if a cluster should be scaled UP using tierConfig thresholds.

        Logic (per metric):
          1. Compute avg and std-dev from recent metrics.
          2. From tierConfig.csv take the limit (cpuTh or *Th fractions) and STD multiplier.
          3. Compute:
               value_for_check = avg + STD * std
             and require:
               value_for_check >= configured_limit

        If at least one metric exceeds its limit, we consider scale-up justified.
        """
        spec = tier_specs.get(tier)
        if not spec:
            return False, [f"Tier {tier} not found in tier specs"]
        
        errors = []
        triggered = []
        std_mult = spec.get("std_mult", 0)
        if std_mult <= 0:
            return False, [f"STD multiplier (STD) for tier {tier} must be > 0"]

        def value_plus_std(name: str,
                           avg_val: Optional[float],
                           std_val: Optional[float]) -> Optional[float]:
            """Return avg + STD * std, or record missing metrics."""
            nonlocal errors
            if avg_val is None or std_val is None:
                errors.append(f"{name} metrics not available (need avg, std)")
                return None
            return avg_val + std_mult * std_val

        def check_metric(name: str, limit: float, value: Optional[float], unit: str = ""):
            nonlocal errors, triggered
            if limit <= 0:
                errors.append(f"{name} threshold not configured (> 0)")
                return
            if value is None:
                return  # already recorded missing metric
            comparison = f"{value:.2f}{unit} >= {limit:.2f}{unit}" if unit else f"{value:.2f} >= {limit:.2f}"
            if value >= limit:
                triggered.append(f"{name}: {comparison}")
            else:
                errors.append(f"{name}: {value:.2f}{unit} < limit {limit:.2f}{unit}")

        # ---------------- CPU (absolute % threshold) ----------------
        cpu_th = spec.get("cpu_th", 0)
        cpu_val = value_plus_std("CPU",
                                 metrics.get("cpu_avg"),
                                 metrics.get("cpu_std"))
        check_metric("CPU", cpu_th, cpu_val, "%")

        # ---------------- Memory (GB, threshold as fraction of tier RAM) ----------------
        ram_limit = spec.get("ram_limit_gb", 0)
        ram_th = spec.get("ram_th", 0)
        if ram_limit > 0 and ram_th > 0:
            mem_safe_limit = ram_limit * ram_th
            mem_val = value_plus_std("Memory",
                                     metrics.get("memory_avg_gb"),
                                     metrics.get("memory_std_gb"))
            check_metric("Memory", mem_safe_limit, mem_val, " GB")
        else:
            errors.append(f"Memory thresholds (ram/ramTh) not properly configured for tier {tier}")

        # ---------------- IOPS (threshold as fraction of tier IOPS limit) ----------------
        iops_limit = spec.get("iops_limit", 0)
        iops_th = spec.get("iops_th", 0)
        if iops_limit > 0 and iops_th > 0:
            iops_safe_limit = iops_limit * iops_th
            iops_val = value_plus_std("IOPS",
                                      metrics.get("iops_avg"),
                                      metrics.get("iops_std"))
            if iops_val is not None:
                check_metric("IOPS", iops_safe_limit, iops_val)
        else:
            print(f"  Warning: IOPS thresholds (iops/iopsTh) not properly configured for tier {tier}")

        # ---------------- Connections (threshold as fraction of tier connection limit) ----------------
        conn_limit = spec.get("connection_limit", 0)
        conn_th = spec.get("conn_th", 0)
        if conn_limit > 0 and conn_th > 0:
            conn_safe_limit = conn_limit * conn_th
            conn_val = value_plus_std("Connections",
                                      metrics.get("connections_avg"),
                                      metrics.get("connections_std"))
            if conn_val is not None:
                check_metric("Connections", conn_safe_limit, conn_val)
        else:
            print(f"  Warning: Connection thresholds (connection/connTh) not properly configured for tier {tier}")

        if errors:
            return False, errors
        if not triggered:
            return False, ["No metrics exceeded scale-up thresholds"]
        return True, triggered
    
    def check_time_based_wait(self, last_updated: str, disk_size_gb: float) -> Tuple[bool, str]:
        """Check if enough time has passed since last update (6 hours for IOPS changes)"""
        if not last_updated or last_updated.lower() in ["false", "null", ""]:
            return True, "No lastUpdated timestamp - proceeding"
        
        # Parse last updated time
        try:
            # Try ISO 8601 format
            if 'T' in last_updated:
                last_updated_dt = datetime.fromisoformat(last_updated.replace('Z', '+00:00'))
            else:
                # Try other formats
                last_updated_dt = datetime.strptime(last_updated, "%Y-%m-%d %H:%M:%S")
            
            # Convert to UTC if not timezone-aware
            if last_updated_dt.tzinfo is None:
                last_updated_dt = last_updated_dt.replace(tzinfo=timezone.utc)
        except Exception as e:
            print(f"  Warning: Could not parse lastUpdated timestamp: {e}")
            return True, "Could not parse timestamp - proceeding"
        
        # Calculate elapsed time
        now = datetime.now(timezone.utc)
        elapsed = now - last_updated_dt
        elapsed_hours = elapsed.total_seconds() / 3600
        
        if elapsed_hours >= IOPS_WAIT_HOURS:
            return True, f"Time check passed: {elapsed_hours:.1f}h elapsed >= {IOPS_WAIT_HOURS}h required"
        else:
            remaining = IOPS_WAIT_HOURS - elapsed_hours
            return False, f"Time check failed: Need {remaining:.1f}h more (elapsed: {elapsed_hours:.1f}h, required: {IOPS_WAIT_HOURS}h)"
    
    def validate_tier_size(self, tier_size: str) -> bool:
        """Validate that tier size is in correct format (e.g., M10, M20, R50)"""
        if not tier_size or not isinstance(tier_size, str):
            return False
        tier_size = tier_size.strip().upper()
        if len(tier_size) < 2:
            return False
        prefix = tier_size[0]
        if prefix not in VALID_TIER_PREFIXES:
            return False
        try:
            tier_num = int(tier_size[1:])
            return MIN_TIER_NUMBER <= tier_num <= MAX_TIER_NUMBER
        except ValueError:
            return False
    
    def validate_disk_size(self, disk_gb: int) -> bool:
        """Validate that disk size is within reasonable bounds"""
        return MIN_DISK_GB <= disk_gb <= MAX_DISK_GB
    
    def update_cluster(self, cluster_name: str, target_instance_size: str = DEFAULT_INSTANCE_SIZE,
                      target_disk_gb: int = DEFAULT_DISK_GB, target_node_count: int = DEFAULT_NODE_COUNT,
                      target_iops: Optional[int] = None) -> bool:
        """Update cluster configuration (scale down)
        
        The payload structure is determined by:
        1. GET /groups/{projectId}/clusters/{clusterName} - returns current cluster config
        2. We modify only the fields we need to change (instanceSize, nodeCount, diskSizeGB)
        3. PUT back the modified config - Atlas API accepts the same structure as GET returns
        
        This approach is safer than constructing payload from scratch because:
        - We preserve all existing fields (autoScaling, labels, etc.)
        - We use the exact structure the API expects
        - We don't risk missing required fields or using wrong field names
        
        IMPORTANT: This function ONLY modifies electableSpecs (replica set nodes).
        It preserves analyticsSpecs and readOnlySpecs (analytics nodes and dedicated search nodes)
        unchanged, so additional nodes are not affected by these scale operations.
        """
        # Validate inputs
        if not self.validate_tier_size(target_instance_size):
            print(f"Error: Invalid tier size format: {target_instance_size}")
            return False
        
        if not self.validate_disk_size(target_disk_gb):
            print(f"Error: Invalid disk size: {target_disk_gb}GB (must be between {MIN_DISK_GB} and {MAX_DISK_GB}GB)")
            return False
        
        if target_node_count < 1 or target_node_count > 50:
            print(f"Error: Invalid node count: {target_node_count} (must be between 1 and 50)")
            return False
        
        if target_iops is not None and (target_iops < 100 or target_iops > 16000):
            print(f"Error: Invalid IOPS value: {target_iops} (must be between 100 and 16000)")
            return False
        
        try:
            # Get current cluster config - this tells us the exact payload structure
            cluster_info = self.get_cluster_details(cluster_name)
            if not cluster_info:
                return False
            
            # Deep copy the cluster config to preserve all fields
            import copy
            update_payload = copy.deepcopy(cluster_info)
            
            # Remove read-only fields that shouldn't be in PATCH request
            read_only_fields = [
                "id", "mongoURI", "connectionStrings", "stateName", 
                "createDate", "updateDate", "links", "groupId",
                "replicationSpec", "mongoURIUpdated", "mongoURIWithOptions",
                "srvAddress", "mongoDBVersion", "numShards", "name",
                "mongoDBMajorVersion", "providerBackupEnabled", "pitEnabled",
                "backupEnabled", "clusterType", "replicationFactor",
                "rootCertType", "terminationProtectionEnabled", "versionReleaseSystem",
                "diskWarmingMode", "encryptionAtRestProvider", "globalClusterSelfManagedSharding",
                "labels", "biConnector", "customOpensslCipherConfigTls13",
                "minimumEnabledTlsProtocol", "tlsCipherConfigMode"
            ]
            for field in read_only_fields:
                update_payload.pop(field, None)
            
            # Handle both old format (providerSettings at top level) and new format (replicationSpecs with regionConfigs)
            # Check if this is the new format (has replicationSpecs with regionConfigs/regionsConfig)
            # New format takes precedence if both exist
            has_new_format = False
            replication_specs = update_payload.get("replicationSpecs", [])
            if replication_specs:
                replication_spec = replication_specs[0]
                if "regionConfigs" in replication_spec or "regionsConfig" in replication_spec:
                    has_new_format = True
            
            # Check if this is the old format (has providerSettings at top level, and not new format)
            if "providerSettings" in update_payload and not has_new_format:
                # Old format - update providerSettings
                update_payload["providerSettings"]["instanceSizeName"] = target_instance_size
                
                # Handle IOPS and volume type: if target_iops is None, remove provisioned IOPS
                if target_iops is not None:
                    update_payload["providerSettings"]["diskIOPS"] = target_iops
                    # Keep or set volumeType to PROVISIONED if IOPS is specified
                    if "volumeType" not in update_payload["providerSettings"]:
                        update_payload["providerSettings"]["volumeType"] = "PROVISIONED"
                    
                    # Update auto-scaling min instance size if present
                    if "autoScaling" in update_payload["providerSettings"]:
                        auto_scaling = update_payload["providerSettings"]["autoScaling"]
                        if "compute" in auto_scaling:
                            # Enable compute auto-scaling so Atlas accepts future scale operations
                            auto_scaling["compute"]["enabled"] = True
                            auto_scaling["compute"]["scaleDownEnabled"] = True
                            if "minInstanceSize" in auto_scaling["compute"]:
                                # Set min to target size (or lower) to allow future adjustments
                                auto_scaling["compute"]["minInstanceSize"] = target_instance_size
                else:
                    # Remove diskIOPS and set volumeType to STANDARD for tiers that don't support provisioned IOPS
                    update_payload["providerSettings"].pop("diskIOPS", None)
                    update_payload["providerSettings"]["volumeType"] = "STANDARD"
                    
                    # Update auto-scaling min/max to target (don't remove, just update to satisfy API validation)
                    # The API validates against current state, so we need to update minInstanceSize
                    if "autoScaling" in update_payload["providerSettings"]:
                        auto_scaling = update_payload["providerSettings"]["autoScaling"]
                        if "compute" in auto_scaling:
                            # Enable compute auto-scaling so Atlas accepts future scale operations
                            auto_scaling["compute"]["enabled"] = True
                            auto_scaling["compute"]["scaleDownEnabled"] = True
                            # Update min and max to target to satisfy validation
                            auto_scaling["compute"]["minInstanceSize"] = target_instance_size
                            # Update max to at least the target size
                            if "maxInstanceSize" in auto_scaling["compute"]:
                                max_size = auto_scaling["compute"]["maxInstanceSize"]
                                try:
                                    max_num = int(max_size[1:]) if max_size.startswith("M") else 0
                                    target_num = int(target_instance_size[1:]) if target_instance_size.startswith("M") else 0
                                    if max_num < target_num:
                                        auto_scaling["compute"]["maxInstanceSize"] = target_instance_size
                                except ValueError:
                                    auto_scaling["compute"]["maxInstanceSize"] = target_instance_size
                    else:
                        # If autoScaling doesn't exist, create it with proper values
                        if "autoScaling" not in update_payload["providerSettings"]:
                            update_payload["providerSettings"]["autoScaling"] = {}
                        if "compute" not in update_payload["providerSettings"]["autoScaling"]:
                            update_payload["providerSettings"]["autoScaling"]["compute"] = {}
                        auto_scaling = update_payload["providerSettings"]["autoScaling"]["compute"]
                        auto_scaling["enabled"] = True
                        auto_scaling["scaleDownEnabled"] = True
                        auto_scaling["minInstanceSize"] = target_instance_size
                        auto_scaling["maxInstanceSize"] = target_instance_size
                
                # Ensure top-level autoScaling is enabled for compute changes
                # NOTE: We deliberately do NOT touch disk auto-scaling or disk size here.
                if "autoScaling" not in update_payload:
                    update_payload["autoScaling"] = {}
                if "compute" not in update_payload["autoScaling"]:
                    update_payload["autoScaling"]["compute"] = {}
                update_payload["autoScaling"]["compute"]["enabled"] = True
                update_payload["autoScaling"]["compute"]["scaleDownEnabled"] = True
                
                # Update replicationSpecs if present (for electableNodes count)
                replication_specs = update_payload.get("replicationSpecs", [])
                if replication_specs:
                    for spec in replication_specs:
                        regions_config = spec.get("regionsConfig", {})
                        for region_name, region_cfg in regions_config.items():
                            region_cfg["electableNodes"] = target_node_count
            elif has_new_format:
                # New format - update replicationSpecs with regionConfigs
                # Get providerName and max instance size from cluster_info before removing providerSettings
                provider_settings = cluster_info.get("providerSettings", {})
                provider_name = provider_settings.get("providerName", "AWS")
                
                # Get current max instance size from regionConfigs auto-scaling config (new format)
                # or from providerSettings (old format fallback)
                current_max = None
                replication_specs_check = cluster_info.get("replicationSpecs", [])
                if replication_specs_check:
                    replication_spec_check = replication_specs_check[0]
                    # Check if it has regionConfigs (array) or regionsConfig (object)
                    region_configs_check = replication_spec_check.get("regionConfigs", [])
                    if not region_configs_check:
                        regions_config_check = replication_spec_check.get("regionsConfig", {})
                        if regions_config_check:
                            # Get first region config
                            first_region = list(regions_config_check.values())[0] if regions_config_check else None
                            if first_region and "autoScaling" in first_region:
                                auto_scaling_check = first_region.get("autoScaling", {})
                                if "compute" in auto_scaling_check:
                                    current_max = auto_scaling_check["compute"].get("maxInstanceSize")
                    else:
                        # Has regionConfigs array
                        if region_configs_check and "autoScaling" in region_configs_check[0]:
                            auto_scaling_check = region_configs_check[0].get("autoScaling", {})
                            if "compute" in auto_scaling_check:
                                current_max = auto_scaling_check["compute"].get("maxInstanceSize")
                
                # Fallback to providerSettings if not found in regionConfigs
                if not current_max and "autoScaling" in provider_settings and "compute" in provider_settings["autoScaling"]:
                    current_max = provider_settings["autoScaling"]["compute"].get("maxInstanceSize")
                
                # If no current max found, or if current max equals target, set max to at least one tier higher
                # API requires maxInstanceSize > minInstanceSize
                if not current_max:
                    # Calculate next tier up from target
                    try:
                        target_num = int(target_instance_size[1:]) if target_instance_size.startswith("M") else 0
                        if target_num > 0:
                            # Get next tier (e.g., M30 -> M40, M40 -> M50)
                            next_tier = TIER_MAP.get(target_num, target_num + 10)
                            current_max = f"M{next_tier}"
                        else:
                            current_max = "M50"  # Default fallback
                    except ValueError:
                        current_max = "M50"  # Default fallback
                else:
                    # Ensure max is at least as large as target, and if equal, make it higher
                    try:
                        max_num = int(current_max[1:]) if current_max.startswith("M") else 0
                        target_num = int(target_instance_size[1:]) if target_instance_size.startswith("M") else 0
                        if max_num <= target_num:
                            # Set max to at least one tier higher
                            next_tier = TIER_MAP.get(target_num, target_num + 10)
                            current_max = f"M{next_tier}"
                    except ValueError:
                        current_max = "M50"  # Default fallback
                
                # Remove old format fields that are not valid for new format
                update_payload.pop("autoScaling", None)
                update_payload.pop("providerSettings", None)
                update_payload.pop("diskSizeGB", None)  # diskSizeGB is in electableSpecs for new format
                
                replication_specs = update_payload.get("replicationSpecs", [])
                if not replication_specs:
                    print(f"Error: No replication specs found for {cluster_name}")
                    return False
                
                # Convert regionsConfig (object) to regionConfigs (array) if needed
                # GET returns regionsConfig as object, but PATCH requires regionConfigs as array
                replication_spec = replication_specs[0]
                # Remove read-only fields from replicationSpec
                replication_spec.pop("id", None)
                replication_spec.pop("numShards", None)
                replication_spec.pop("zoneName", None)
                if "regionsConfig" in replication_spec and "regionConfigs" not in replication_spec:
                    # Convert object to array format
                    regions_config_obj = replication_spec.pop("regionsConfig")
                    region_configs = []
                    for region_name, region_data in regions_config_obj.items():
                        # Get priority from existing data
                        priority = region_data.get("priority", 7)
                        
                        # Create electableSpecs with target values (for this scale operation)
                        electable_specs = {
                            "instanceSize": target_instance_size,
                            "nodeCount": target_node_count,
                            "diskSizeGB": int(target_disk_gb)  # Ensure integer, not float
                        }
                        
                        # Add IOPS if target_iops is provided
                        if target_iops is not None:
                            electable_specs["diskIOPS"] = target_iops
                            electable_specs["ebsVolumeType"] = "PROVISIONED"
                        else:
                            # Use STANDARD volume type when no IOPS specified
                            electable_specs["ebsVolumeType"] = "STANDARD"
                        
                        # Ensure maxInstanceSize is greater than minInstanceSize (API requirement)
                        # If current_max equals target, set it to at least one tier higher
                        effective_max = current_max
                        if effective_max == target_instance_size:
                            try:
                                target_num = int(target_instance_size[1:]) if target_instance_size.startswith("M") else 0
                                if target_num > 0:
                                    next_tier = TIER_MAP.get(target_num, target_num + 10)
                                    effective_max = f"M{next_tier}"
                                else:
                                    effective_max = "M50"
                            except ValueError:
                                effective_max = "M50"
                        
                        # Start from existing autoScaling config to preserve diskGB settings
                        auto_scaling_cfg = copy.deepcopy(region_data.get("autoScaling", {}))
                        compute_cfg_new = auto_scaling_cfg.get("compute", {}) or {}
                        compute_cfg_new["enabled"] = True
                        compute_cfg_new["scaleDownEnabled"] = True
                        compute_cfg_new["minInstanceSize"] = target_instance_size
                        compute_cfg_new["maxInstanceSize"] = effective_max  # Must be > minInstanceSize
                        auto_scaling_cfg["compute"] = compute_cfg_new

                        # Create regionConfig structure matching Atlas UI format
                        region_config = {
                            "priority": priority,
                            "regionName": region_name,
                            "providerName": provider_name,
                            # IMPORTANT: diskGB auto-scaling is preserved via auto_scaling_cfg
                            "autoScaling": auto_scaling_cfg,
                            "electableSpecs": electable_specs
                        }
                        
                        # Preserve analyticsSpecs and readOnlySpecs if they exist
                        # Sync with electableSpecs if nodeCount is 0 (placeholder specs) to avoid Atlas rejection
                        if "analyticsSpecs" in region_data:
                            analytics_specs = copy.deepcopy(region_data["analyticsSpecs"])
                            analytics_node_count = analytics_specs.get("nodeCount", 0)
                            if analytics_node_count == 0:
                                # Placeholder spec - sync with electableSpecs
                                analytics_specs["instanceSize"] = target_instance_size
                                analytics_specs["diskSizeGB"] = int(target_disk_gb)
                                if target_iops is not None:
                                    analytics_specs["diskIOPS"] = target_iops
                                    analytics_specs["ebsVolumeType"] = "PROVISIONED"
                                else:
                                    analytics_specs.pop("diskIOPS", None)
                                    analytics_specs["ebsVolumeType"] = "STANDARD"
                                print(f"  Synced analyticsSpecs (nodeCount=0) with electableSpecs")
                            else:
                                print(f"  Preserving analyticsSpecs (nodeCount={analytics_node_count}) unchanged")
                            region_config["analyticsSpecs"] = analytics_specs
                        
                        if "readOnlySpecs" in region_data:
                            readonly_specs = copy.deepcopy(region_data["readOnlySpecs"])
                            readonly_node_count = readonly_specs.get("nodeCount", 0)
                            if readonly_node_count == 0:
                                # Placeholder spec - sync with electableSpecs
                                readonly_specs["instanceSize"] = target_instance_size
                                readonly_specs["diskSizeGB"] = int(target_disk_gb)
                                if target_iops is not None:
                                    readonly_specs["diskIOPS"] = target_iops
                                    readonly_specs["ebsVolumeType"] = "PROVISIONED"
                                else:
                                    readonly_specs.pop("diskIOPS", None)
                                    readonly_specs["ebsVolumeType"] = "STANDARD"
                                print(f"  Synced readOnlySpecs (nodeCount=0) with electableSpecs")
                            else:
                                print(f"  Preserving readOnlySpecs (nodeCount={readonly_node_count}) unchanged")
                            region_config["readOnlySpecs"] = readonly_specs
                        
                        region_configs.append(region_config)
                    replication_spec["regionConfigs"] = region_configs
                
                # Update the first replication spec's region config
                region_configs = replication_spec.get("regionConfigs", [])
                if not region_configs:
                    print(f"Error: No region configs found for {cluster_name}")
                    return False
                
                # Update electable specs - modify only instanceSize, nodeCount, diskSizeGB
                # IMPORTANT: Only modify electableSpecs (replica set nodes), preserve analyticsSpecs and readOnlySpecs
                region_config = region_configs[0]
                
                # Log what additional node types exist (for visibility)
                if "analyticsSpecs" in region_config:
                    node_count = region_config["analyticsSpecs"].get("nodeCount", 0)
                    if node_count == 0:
                        print(f"  Found analyticsSpecs (nodeCount=0) - will sync with electableSpecs")
                    else:
                        print(f"  Found analyticsSpecs (nodeCount={node_count}) - will preserve unchanged")
                if "readOnlySpecs" in region_config:
                    node_count = region_config["readOnlySpecs"].get("nodeCount", 0)
                    if node_count == 0:
                        print(f"  Found readOnlySpecs (nodeCount=0) - will sync with electableSpecs")
                    else:
                        print(f"  Found readOnlySpecs (nodeCount={node_count}) - will preserve unchanged")
                
                # Ensure providerName is set (required for v2 API)
                if "providerName" not in region_config:
                    region_config["providerName"] = provider_name
                    
                if "electableSpecs" in region_config:
                    region_config["electableSpecs"]["instanceSize"] = target_instance_size
                    region_config["electableSpecs"]["nodeCount"] = target_node_count
                    # Preserve disk size: use existing value if present, otherwise keep current target_disk_gb
                    if "diskSizeGB" not in region_config["electableSpecs"]:
                        region_config["electableSpecs"]["diskSizeGB"] = int(target_disk_gb)
                    
                    # Handle IOPS: if target_iops is provided, set it; if None, remove it (use default)
                    if target_iops is not None:
                        region_config["electableSpecs"]["diskIOPS"] = target_iops
                        region_config["electableSpecs"]["ebsVolumeType"] = "PROVISIONED"
                    else:
                        # Remove diskIOPS and set to STANDARD
                        region_config["electableSpecs"].pop("diskIOPS", None)
                        region_config["electableSpecs"]["ebsVolumeType"] = "STANDARD"
                else:
                    print(f"Error: No electableSpecs found in region config for {cluster_name}")
                    return False
                
                # Sync analyticsSpecs and readOnlySpecs with electableSpecs when they have nodeCount: 0
                # Atlas requires consistency across all specs in the same regionConfig, even for placeholder specs
                if "analyticsSpecs" in region_config:
                    analytics_node_count = region_config["analyticsSpecs"].get("nodeCount", 0)
                    if analytics_node_count == 0:
                        # Placeholder spec - sync with electableSpecs to avoid Atlas rejection
                        region_config["analyticsSpecs"]["instanceSize"] = target_instance_size
                        region_config["analyticsSpecs"]["diskSizeGB"] = int(target_disk_gb)
                        if target_iops is not None:
                            region_config["analyticsSpecs"]["diskIOPS"] = target_iops
                            region_config["analyticsSpecs"]["ebsVolumeType"] = "PROVISIONED"
                        else:
                            region_config["analyticsSpecs"].pop("diskIOPS", None)
                            region_config["analyticsSpecs"]["ebsVolumeType"] = "STANDARD"
                        print(f"  Synced analyticsSpecs (nodeCount=0) with electableSpecs")
                    else:
                        print(f"  Preserving analyticsSpecs (nodeCount={analytics_node_count}) unchanged")
                
                if "readOnlySpecs" in region_config:
                    readonly_node_count = region_config["readOnlySpecs"].get("nodeCount", 0)
                    if readonly_node_count == 0:
                        # Placeholder spec - sync with electableSpecs to avoid Atlas rejection
                        region_config["readOnlySpecs"]["instanceSize"] = target_instance_size
                        region_config["readOnlySpecs"]["diskSizeGB"] = int(target_disk_gb)
                        if target_iops is not None:
                            region_config["readOnlySpecs"]["diskIOPS"] = target_iops
                            region_config["readOnlySpecs"]["ebsVolumeType"] = "PROVISIONED"
                        else:
                            region_config["readOnlySpecs"].pop("diskIOPS", None)
                            region_config["readOnlySpecs"]["ebsVolumeType"] = "STANDARD"
                        print(f"  Synced readOnlySpecs (nodeCount=0) with electableSpecs")
                    else:
                        print(f"  Preserving readOnlySpecs (nodeCount={readonly_node_count}) unchanged")
                
                # Enable compute auto-scaling (scaleDownEnabled required by Atlas API)
                # IMPORTANT: Do not modify disk auto-scaling (diskGB) here – keep it as-is
                if "autoScaling" not in region_config:
                    region_config["autoScaling"] = {}
                
                compute_cfg = region_config["autoScaling"].get("compute", {}) or {}
                compute_cfg["enabled"] = True
                compute_cfg["scaleDownEnabled"] = True
                compute_cfg["minInstanceSize"] = target_instance_size
                
                # Ensure maxInstanceSize is greater than minInstanceSize (API requirement)
                # If current_max equals target, set it to at least one tier higher
                if current_max == target_instance_size:
                    try:
                        target_num = int(target_instance_size[1:]) if target_instance_size.startswith("M") else 0
                        if target_num > 0:
                            next_tier = TIER_MAP.get(target_num, target_num + 10)
                            current_max = f"M{next_tier}"
                        else:
                            current_max = "M50"
                    except ValueError:
                        current_max = "M50"
                
                compute_cfg["maxInstanceSize"] = current_max
                region_config["autoScaling"]["compute"] = compute_cfg
            
            # Make PATCH request - Atlas API uses PATCH, not PUT
            # API endpoint: PATCH /groups/{projectId}/clusters/{clusterName}
            # Use v2 API for cluster updates (required for new format with replicationSpecs)
            url = f"https://cloud.mongodb.com/api/atlas/v2/groups/{self.project_id}/clusters/{cluster_name}"
            
            # v2 API requires version-specific headers
            headers = {
                "Content-Type": "application/vnd.atlas.2024-10-23+json",
                "Accept": "application/vnd.atlas.2024-10-23+json"
            }
            
            # Log the request
            print("\n" + "=" * 80)
            print(f"API REQUEST: PATCH {url}")
            print("-" * 80)
            print(f"Headers: {json.dumps(headers, indent=2)}")
            print(f"Request Body: {json.dumps(update_payload, indent=2)}")
            print("=" * 80)
            
            response = self.client.session.patch(url, json=update_payload, headers=headers)
            
            # Log the response
            print("\n" + "=" * 80)
            print(f"API RESPONSE: Status {response.status_code}")
            print("-" * 80)
            print(f"Headers: {dict(response.headers)}")
            try:
                response_json = response.json()
                print(f"Response Body: {json.dumps(response_json, indent=2)}")
            except (ValueError, json.JSONDecodeError) as e:
                print(f"Response Body (text, JSON decode error: {e}): {response.text[:500]}")
            print("=" * 80 + "\n")
            
            response.raise_for_status()
            
            print(f"  Update request successful. Response: {response.status_code}")
            return True
        except requests.exceptions.HTTPError as e:
            print(f"Error updating cluster: {e}")
            if hasattr(e.response, 'text'):
                print(f"Response body: {e.response.text}")
            return False
        except Exception as e:
            print(f"Error updating cluster: {e}")
            return False
    
    def update_config_timestamps(self, config_file: str, cluster_name: str,
                                 update_tier: bool, update_iops: bool):
        """Update lastTierUpdate / lastIopsUpdate fields in JSON config"""
        if not (update_tier or update_iops):
            return
        
        try:
            script_dir = os.path.dirname(os.path.abspath(__file__))
            project_root = os.path.dirname(script_dir)
            config_path = os.path.join(project_root, config_file)
            
            with open(config_path, 'r') as f:
                data = json.load(f)
            
            updated_fields = []
            now_iso = datetime.now(timezone.utc).isoformat()
            for entry in data:
                if entry.get('clusterName') == cluster_name:
                    if update_tier:
                        entry['lastTierUpdate'] = now_iso
                        updated_fields.append('lastTierUpdate')
                    if update_iops:
                        entry['lastIopsUpdate'] = now_iso
                        updated_fields.append('lastIopsUpdate')
                    break
            
            if updated_fields:
                with open(config_path, 'w') as f:
                    json.dump(data, f, indent=2)
                print(f"  Updated {', '.join(updated_fields)} for {cluster_name}")
            else:
                print(f"  Warning: Could not find {cluster_name} in config file to update timestamps")
        except Exception as e:
            print(f"  Warning: Could not update config file: {e}")
    
    def process_cluster(self, cluster_name: str, last_tier_update: str,
                       last_iops_update: str, base_tier: str,
                       scale_down_tier: str, base_iops: Optional[str],
                       scale_iops: Optional[str], config_file: str):
        """Process a single cluster"""
        print("")
        print("=" * 50)
        print(f"Processing cluster: {cluster_name}")
        print("=" * 50)
        
        # Check if scale-up is needed (baseTier != scaleDownTier OR IOPS differs)
        tier_change_needed = base_tier and scale_down_tier and base_tier != scale_down_tier
        
        # Check if IOPS change is needed
        iops_change_needed = False
        target_iops_cfg = base_iops.strip() if base_iops and base_iops.strip() else ""
        current_iops_cfg = scale_iops.strip() if scale_iops and scale_iops.strip() else ""
        if target_iops_cfg != current_iops_cfg:
            iops_change_needed = True
        
        if not tier_change_needed and not iops_change_needed:
            print(f"Skipping: No scale-up needed (baseTier={base_tier}, scaleDownTier={scale_down_tier}, baseIops={base_iops}, scaleIops={scale_iops})")
            return
        
        if tier_change_needed:
            print(f"Target: Scale up from {scale_down_tier} to {base_tier}")
        else:
            print(f"Target: Keep tier {scale_down_tier or base_tier}, scale up IOPS only")
        
        if iops_change_needed:
            if target_iops_cfg:
                print(f"Target IOPS: {target_iops_cfg} (base configuration)")
            else:
                print(f"Target IOPS: Default/STANDARD (base configuration, removing provisioned IOPS)")
        
        # Get cluster details (for metrics, auto-scaling bounds, and current disk size)
        cluster_info = self.get_cluster_details(cluster_name)
        if not cluster_info:
            print(f"Error: Could not retrieve cluster details for {cluster_name}")
            return
        
        disk_size_gb = cluster_info.get("diskSizeGB", 0)
        
        print(f"Current tier: {scale_down_tier or base_tier}")
        print(f"Current disk size: {disk_size_gb}GB")

        # ------------------------------------------------------------------
        # Validate that the target scale-up tier is within auto-scaling bounds
        # ------------------------------------------------------------------
        if tier_change_needed:
            target_tier = base_tier
            min_tier = None
            max_tier = None

            # Try to read autoScaling bounds from replicationSpecs (advanced cluster format)
            replication_specs_info = cluster_info.get("replicationSpecs", [])
            if replication_specs_info:
                spec0 = replication_specs_info[0]
                region_configs_info = spec0.get("regionConfigs") or []
                if not region_configs_info and spec0.get("regionsConfig"):
                    # regionsConfig is an object keyed by region name
                    regions_obj = spec0.get("regionsConfig") or {}
                    if regions_obj:
                        region_configs_info = [list(regions_obj.values())[0]]
                if region_configs_info:
                    rc0 = region_configs_info[0]
                    compute_cfg = rc0.get("autoScaling", {}).get("compute", {})
                    min_tier = compute_cfg.get("minInstanceSize")
                    max_tier = compute_cfg.get("maxInstanceSize")

            # Fallback: read from providerSettings.autoScaling (older/simple format)
            if not min_tier and not max_tier:
                provider_settings = cluster_info.get("providerSettings", {})
                compute_cfg = provider_settings.get("autoScaling", {}).get("compute", {})
                min_tier = compute_cfg.get("minInstanceSize") or min_tier
                max_tier = compute_cfg.get("maxInstanceSize") or max_tier

            def _tier_to_int(tier_str: Optional[str]) -> Optional[int]:
                if not tier_str or not isinstance(tier_str, str):
                    return None
                tier_str = tier_str.strip()
                if not tier_str:
                    return None
                try:
                    if tier_str.upper().startswith("M"):
                        return int(tier_str[1:])
                    return int(tier_str)
                except (ValueError, TypeError):
                    return None

            target_num = _tier_to_int(target_tier)
            min_num = _tier_to_int(min_tier)
            max_num = _tier_to_int(max_tier)

            if min_tier or max_tier:
                print("Auto-scaling bounds from cluster configuration:")
                print(f"  minInstanceSize: {min_tier if min_tier else 'N/A'}")
                print(f"  maxInstanceSize: {max_tier if max_tier else 'N/A'}")

            # Enforce bounds only when we could parse the values
            if target_num is not None:
                # Check lower bound: target must not be below configured minimum
                if min_num is not None and target_num < min_num:
                    print("✗ Scale-up target tier is below auto-scaling minimum.")
                    print(f"  Configured minInstanceSize: {min_tier}")
                    print(f"  Requested baseTier:        {target_tier}")
                    print("  Rejecting scale-up: update autoScaling bounds or adjust autoScaling settings.")
                    return
                # Check upper bound: target must not exceed max
                if max_num is not None and target_num > max_num:
                    print("✗ Scale-up target tier is above auto-scaling maximum.")
                    print(f"  Configured maxInstanceSize: {max_tier}")
                    print(f"  Requested baseTier:         {target_tier}")
                    print("  Rejecting scale-up: update autoScaling bounds or adjust autoScaling settings.")
                    return
        
        # Check if IOPS was changed in the last 6 hours (regardless of whether IOPS change is needed)
        skip_iops_change = False
        
        print("Checking if IOPS was changed in the last 6 hours...")
        time_ok, time_msg = self.check_time_based_wait(last_iops_update, disk_size_gb)
        print(f"  {time_msg}")
        
        if not time_ok:
            # IOPS was changed in the last 6 hours
            if tier_change_needed and iops_change_needed:
                # Both tier and IOPS need modification - update only tier, skip IOPS
                print("  Less than 6 hours since last IOPS change.")
                print("  Proceeding with tier change only (IOPS change will be skipped)")
                skip_iops_change = True
            elif iops_change_needed:
                # Only IOPS needs modification - do nothing
                print("  Less than 6 hours since last IOPS change.")
                print("  Skipping scale-up: IOPS change requires 6 hours wait")
                print(f"  No action taken for {cluster_name}")
                return
            else:
                # Only tier change needed, no IOPS change - proceed normally
                print("  Less than 6 hours since last IOPS change, but only tier change needed - proceeding")
        else:
            # No recent IOPS change - proceed normally
            print("  No recent IOPS change - proceeding with scale-up")
        
        # All checks passed - scale up
        print("")
        print("✓ Conditions met. Proceeding with scale-up...")
        
        # Determine target instance size
        if tier_change_needed:
            # Use baseTier when scaling up
            target_size = base_tier
        else:
            # When only IOPS is changing, get current instance size from cluster
            # This ensures we keep the current tier
            current_instance_size = cluster_info.get("providerSettings", {}).get("instanceSizeName")
            if not current_instance_size:
                # Try to get from replicationSpecs if new format
                replication_specs = cluster_info.get("replicationSpecs", [])
                if replication_specs:
                    if replication_specs[0].get("regionConfigs"):
                        region_config = replication_specs[0]["regionConfigs"][0]
                        if "electableSpecs" in region_config:
                            current_instance_size = region_config["electableSpecs"].get("instanceSize")
            
            # Use current instance size if available, otherwise fallback to baseTier
            target_size = current_instance_size if current_instance_size else base_tier
        
        # Parse target IOPS from CSV
        target_iops = None
        if skip_iops_change:
            # Skip IOPS change - preserve current IOPS from cluster
            print("  Skipping IOPS change (less than 6 hours since last IOPS update)")
            # Get current IOPS from cluster to preserve it
            current_iops = cluster_info.get("providerSettings", {}).get("diskIOPS")
            if not current_iops:
                # Try to get from replicationSpecs if new format
                replication_specs = cluster_info.get("replicationSpecs", [])
                if replication_specs and replication_specs[0].get("regionConfigs"):
                    region_config = replication_specs[0]["regionConfigs"][0]
                    if "electableSpecs" in region_config:
                        current_iops = region_config["electableSpecs"].get("diskIOPS")
            if current_iops:
                target_iops = current_iops
                print(f"  Preserving current IOPS: {target_iops}")
            else:
                target_iops = None
                print("  No current IOPS to preserve")
        elif base_iops and base_iops.strip():
            try:
                target_iops = int(base_iops.strip())
            except ValueError:
                print(f"  Warning: Invalid baseIops value '{base_iops}', using default tier IOPS")
                target_iops = None
        else:
            target_iops = None
        
        # Get current disk size to preserve it - ALWAYS keep the same disk size
        current_disk_gb = int(disk_size_gb)
        
        # If target_iops is None (scaleDownIops was null/empty), don't set diskIOPS
        # This will use STANDARD volume type with default IOPS for that disk size
        if target_iops is None and not skip_iops_change:
            print(f"  Not setting diskIOPS - will use default IOPS for disk size {current_disk_gb}GB (STANDARD volume type)")
        
        # Only update cluster if all checks passed (time check, safety checks, etc.)
        # The timestamp is only updated if the scale-up request is successfully submitted
        if self.update_cluster(cluster_name, 
                              target_instance_size=target_size,
                              target_disk_gb=current_disk_gb,
                              target_node_count=DEFAULT_NODE_COUNT,
                              target_iops=target_iops):
            print(f"✓ Scale-up request submitted for {cluster_name} to {target_size}")
            if skip_iops_change:
                print(f"  IOPS change skipped (preserved current IOPS: {target_iops if target_iops else 'STANDARD'})")
            elif target_iops:
                print(f"  With provisioned IOPS: {target_iops}")
            else:
                print(f"  Using default IOPS for tier {target_size}")
            # Only update timestamps after successful scale-up submission
            # If IOPS change was skipped due to time constraint, don't update lastIopsUpdate
            self.update_config_timestamps(
                config_file, cluster_name,
                update_tier=tier_change_needed,
                update_iops=iops_change_needed and not skip_iops_change
            )
        else:
            print(f"✗ Failed to submit scale-up request for {cluster_name}")
            # Timestamp is NOT updated when scale-up fails or is blocked


def main():
    parser = argparse.ArgumentParser(
        description="Check usage conditions and scale up Atlas clusters",
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    
    parser.add_argument("--project-id", type=str, 
                       default=os.getenv("ATLAS_PROJECT_ID"),
                       help="MongoDB Atlas project ID (or set ATLAS_PROJECT_ID env var)")
    parser.add_argument("--public-key", type=str, 
                       default=os.getenv("ATLAS_PUBLIC_KEY"),
                       help="MongoDB Atlas public API key (or set ATLAS_PUBLIC_KEY env var)")
    parser.add_argument("--private-key", type=str,
                       default=os.getenv("ATLAS_PRIVATE_KEY"),
                       help="MongoDB Atlas private API key (or set ATLAS_PRIVATE_KEY env var)")
    parser.add_argument("--config-file", "--csv-file", dest="config_file",
                       type=str, default="clusterConfig.json",
                       help="JSON file with cluster information")
    parser.add_argument("--tier-specs", type=str, default="tierConfig.csv",
                       help="CSV file with tier specifications and thresholds")
    parser.add_argument("--cluster-name", type=str, default=None,
                       help="Process only the specified cluster (for testing)")
    
    args = parser.parse_args()
    
    if not args.project_id:
        print("Error: --project-id is required (or set ATLAS_PROJECT_ID env var)")
        sys.exit(1)
    if not args.public_key:
        print("Error: --public-key is required (or set ATLAS_PUBLIC_KEY env var)")
        sys.exit(1)
    if not args.private_key:
        print("Error: --private-key is required (or set ATLAS_PRIVATE_KEY env var)")
        sys.exit(1)
    
    # Initialize checker
    checker = ScaleUpChecker(
        args.public_key, args.private_key, args.project_id,
        metrics_period=DEFAULT_METRICS_PERIOD
    )
    
    # Load tier specs
    tier_specs = checker.load_tier_specs(args.tier_specs)
    if not tier_specs:
        print("Warning: No tier specs loaded")
    
    # Read config and process clusters
    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.dirname(script_dir)
    config_path = os.path.join(project_root, args.config_file)
    
    if not os.path.exists(config_path):
        print(f"Error: Config file not found: {config_path}")
        sys.exit(1)
    
    try:
        with open(config_path, 'r') as f:
            cluster_entries = json.load(f)
    except json.JSONDecodeError as e:
        print(f"Error: Could not parse config file {config_path}: {e}")
        sys.exit(1)
    
    for entry in cluster_entries:
        cluster_name = (entry.get('clusterName') or '').strip()
        if not cluster_name:
            continue
        
        # Filter by cluster name if specified
        if args.cluster_name and cluster_name != args.cluster_name:
            print(f"Skipping {cluster_name} (only processing {args.cluster_name})")
            continue
        
        last_tier_update = (entry.get('lastTierUpdate') or '').strip()
        last_iops_update = (entry.get('lastIopsUpdate') or '').strip()
        base_tier = (entry.get('baseTier') or '').strip()
        scale_down_tier = (entry.get('scaleDownTier') or '').strip()
        base_iops = (entry.get('baseIops') or '').strip() or None
        scale_iops = (entry.get('scaleDownIops') or '').strip() or None
        
        if not base_tier or not scale_down_tier:
            print(f"Skipping {cluster_name}: Missing baseTier or scaleDownTier")
            continue
        
        checker.process_cluster(
            cluster_name, last_tier_update, last_iops_update,
            base_tier, scale_down_tier,
            base_iops, scale_iops,
            args.config_file
        )


if __name__ == "__main__":
    main()

