import pandas as pd

class FilterDataUtilization():
    def __init__(self, list_time_series):
        self.__list_time_series = list(list_time_series)
        
    def to_dataframe(self):
        records = []
        
        for series in self.__list_time_series:
            resource_labels = series.resource.labels
            metric_labels = series.metric.labels
            
            volume_name = metric_labels.get("volume_name", {})
            project_id = resource_labels.get("project_id", {})
            pod_name = resource_labels.get("pod_name", {})
            namespace_name = resource_labels.get("namespace_name", {})
            location = resource_labels.get("location", {})
            cluster_name = resource_labels.get("cluster_name", {})
            
            for point in series.points:
                timestamp_start = point.interval.start_time.timestamp()
                timestamp_end = point.interval.end_time.timestamp()
                utilization = point.value.double_value
                
                records.append({
                    "timestamp_start": pd.to_datetime(timestamp_start, unit="s"),
                    "timestamp_end": pd.to_datetime(timestamp_end, unit="s"),
                    "project_id": project_id,
                    "cluster_name": cluster_name,
                    "location": location,
                    "namespace_name": namespace_name,
                    "pod_name": pod_name,
                    "volume_name": volume_name,
                    "utilization": utilization
                })
    
        df = pd.DataFrame(records)
        return df
            
            
    
    
